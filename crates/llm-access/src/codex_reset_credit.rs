//! Idempotent application service for explicit Codex reset-credit consumption.

use async_trait::async_trait;
use llm_access_core::store::{
    CodexResetCreditAttemptResult, CodexResetCreditAttemptState, CodexResetCreditClaimOutcome,
    CodexResetCreditClaimRequest, CodexResetCreditFinishOutcome, CodexResetCreditFinishRequest,
    CodexResetCreditStore, CODEX_RESET_CREDIT_CREDIT_ID_MAX_BYTES,
    CODEX_RESET_CREDIT_IDEMPOTENCY_KEY_MAX_BYTES, MAX_CODEX_RESET_CREDIT_LEASE_MS,
};

use crate::codex_status::{
    ResetCreditConsumeUpstreamResult, ResetCreditUpstreamFailure, ResetCreditUpstreamFailureKind,
};

const RESET_CREDIT_LEASE_DURATION_MS: i64 = MAX_CODEX_RESET_CREDIT_LEASE_MS;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResetCreditConsumeRequest {
    pub(crate) idempotency_key: String,
    pub(crate) credit_id: Option<String>,
}

impl ResetCreditConsumeRequest {
    pub(crate) fn new(
        idempotency_key: String,
        credit_id: Option<String>,
    ) -> Result<Self, &'static str> {
        validate_external_identifier(
            "idempotency_key",
            &idempotency_key,
            CODEX_RESET_CREDIT_IDEMPOTENCY_KEY_MAX_BYTES,
        )?;
        if let Some(credit_id) = credit_id.as_deref() {
            validate_external_identifier(
                "credit_id",
                credit_id,
                CODEX_RESET_CREDIT_CREDIT_ID_MAX_BYTES,
            )?;
        }
        Ok(Self {
            idempotency_key,
            credit_id,
        })
    }
}

fn validate_external_identifier(
    name: &'static str,
    value: &str,
    max_bytes: usize,
) -> Result<(), &'static str> {
    if value.trim().is_empty() {
        return Err(match name {
            "credit_id" => "credit_id must not be empty",
            _ => "idempotency_key must not be empty",
        });
    }
    if value.len() > max_bytes {
        return Err(match name {
            "credit_id" => "credit_id is too long",
            _ => "idempotency_key is too long",
        });
    }
    if value.chars().any(char::is_control) {
        return Err(match name {
            "credit_id" => "credit_id must not contain control characters",
            _ => "idempotency_key must not contain control characters",
        });
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResetCreditAccountBinding {
    pub(crate) account_name: String,
    pub(crate) account_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResetCreditAuditContext {
    pub(crate) actor_fingerprint: String,
    pub(crate) client_ip: Option<String>,
    pub(crate) request_id: Option<String>,
    pub(crate) trace_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResetCreditConsumeResult {
    pub(crate) code: String,
    pub(crate) windows_reset: i64,
    pub(crate) replayed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ResetCreditConsumeServiceError {
    StoreUnavailable,
    Busy { remaining_lease_ms: u64, retry_after_seconds: u64 },
    Conflict,
    LostClaim,
    Upstream { error: String, replayed: bool, retryable: bool },
}

#[async_trait]
pub(crate) trait ResetCreditUpstream: Send + Sync {
    async fn consume(
        &self,
        idempotency_key: &str,
        credit_id: Option<&str>,
    ) -> Result<ResetCreditConsumeUpstreamResult, ResetCreditUpstreamFailure>;

    async fn refresh_usage_after_success(&self) -> anyhow::Result<()>;
}

pub(crate) async fn consume_reset_credit(
    store: &dyn CodexResetCreditStore,
    upstream: &(dyn ResetCreditUpstream + Send + Sync),
    binding: &ResetCreditAccountBinding,
    request: &ResetCreditConsumeRequest,
    audit: &ResetCreditAuditContext,
) -> Result<ResetCreditConsumeResult, ResetCreditConsumeServiceError> {
    let claim = store
        .claim_codex_reset_credit_attempt(CodexResetCreditClaimRequest {
            idempotency_key: request.idempotency_key.clone(),
            account_name: binding.account_name.clone(),
            account_id: binding.account_id.clone(),
            credit_id: request.credit_id.clone(),
            actor_fingerprint: audit.actor_fingerprint.clone(),
            client_ip: audit.client_ip.clone(),
            request_id: audit.request_id.clone(),
            trace_id: audit.trace_id.clone(),
            lease_duration_ms: RESET_CREDIT_LEASE_DURATION_MS,
        })
        .await
        .map_err(|_| ResetCreditConsumeServiceError::StoreUnavailable)?;

    let claim_token = match claim {
        CodexResetCreditClaimOutcome::Claimed {
            claim_token, ..
        } => claim_token,
        CodexResetCreditClaimOutcome::Replay(result) => return replay_result(result),
        CodexResetCreditClaimOutcome::Busy {
            remaining_lease_ms, ..
        } => {
            return Err(ResetCreditConsumeServiceError::Busy {
                remaining_lease_ms,
                retry_after_seconds: remaining_lease_ms.saturating_add(999) / 1_000,
            });
        },
        CodexResetCreditClaimOutcome::Conflict => {
            return Err(ResetCreditConsumeServiceError::Conflict);
        },
    };

    match upstream
        .consume(&request.idempotency_key, request.credit_id.as_deref())
        .await
    {
        Ok(result) => {
            let persisted = finish_claim(store, CodexResetCreditFinishRequest {
                idempotency_key: request.idempotency_key.clone(),
                claim_token,
                state: CodexResetCreditAttemptState::Completed,
                upstream_request_id: result.upstream_request_id,
                result_code: Some(result.code),
                windows_reset: Some(result.windows_reset),
                sanitized_error: None,
            })
            .await?;
            let response = completed_result(persisted, false)?;
            if let Err(error) = upstream.refresh_usage_after_success().await {
                tracing::warn!(
                    account_name = %binding.account_name,
                    error = %error,
                    "Codex usage refresh failed after durable reset-credit completion",
                );
            }
            Ok(response)
        },
        Err(error) => {
            let state = match error.kind {
                ResetCreditUpstreamFailureKind::Retryable => {
                    CodexResetCreditAttemptState::Retryable
                },
                ResetCreditUpstreamFailureKind::Permanent => CodexResetCreditAttemptState::Failed,
            };
            let persisted = finish_claim(store, CodexResetCreditFinishRequest {
                idempotency_key: request.idempotency_key.clone(),
                claim_token,
                state,
                upstream_request_id: error.upstream_request_id,
                result_code: Some(error.audit_code),
                windows_reset: None,
                sanitized_error: Some(error.sanitized_error),
            })
            .await?;
            upstream_error_result(persisted, false)
        },
    }
}

async fn finish_claim(
    store: &dyn CodexResetCreditStore,
    request: CodexResetCreditFinishRequest,
) -> Result<CodexResetCreditAttemptResult, ResetCreditConsumeServiceError> {
    match store
        .finish_codex_reset_credit_attempt(request)
        .await
        .map_err(|_| ResetCreditConsumeServiceError::StoreUnavailable)?
    {
        CodexResetCreditFinishOutcome::Finished(result) => Ok(result),
        CodexResetCreditFinishOutcome::LostClaim => Err(ResetCreditConsumeServiceError::LostClaim),
    }
}

fn replay_result(
    result: CodexResetCreditAttemptResult,
) -> Result<ResetCreditConsumeResult, ResetCreditConsumeServiceError> {
    match result.state {
        CodexResetCreditAttemptState::Completed => completed_result(result, true),
        CodexResetCreditAttemptState::Failed => upstream_error_result(result, true),
        CodexResetCreditAttemptState::Processing | CodexResetCreditAttemptState::Retryable => {
            Err(ResetCreditConsumeServiceError::StoreUnavailable)
        },
    }
}

fn completed_result(
    result: CodexResetCreditAttemptResult,
    replayed: bool,
) -> Result<ResetCreditConsumeResult, ResetCreditConsumeServiceError> {
    if result.state != CodexResetCreditAttemptState::Completed {
        return Err(ResetCreditConsumeServiceError::StoreUnavailable);
    }
    let code = result
        .result_code
        .ok_or(ResetCreditConsumeServiceError::StoreUnavailable)?;
    let windows_reset = result
        .windows_reset
        .ok_or(ResetCreditConsumeServiceError::StoreUnavailable)?;
    Ok(ResetCreditConsumeResult {
        code,
        windows_reset,
        replayed,
    })
}

fn upstream_error_result(
    result: CodexResetCreditAttemptResult,
    replayed: bool,
) -> Result<ResetCreditConsumeResult, ResetCreditConsumeServiceError> {
    let retryable = match result.state {
        CodexResetCreditAttemptState::Retryable => true,
        CodexResetCreditAttemptState::Failed => false,
        CodexResetCreditAttemptState::Processing | CodexResetCreditAttemptState::Completed => {
            return Err(ResetCreditConsumeServiceError::StoreUnavailable);
        },
    };
    Err(ResetCreditConsumeServiceError::Upstream {
        error: result
            .sanitized_error
            .unwrap_or_else(|| "Codex reset-credit upstream failed".to_string()),
        replayed,
        retryable,
    })
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc, Mutex,
        },
    };

    use async_trait::async_trait;
    use llm_access_core::store::{
        CodexResetCreditAttemptResult, CodexResetCreditAttemptState, CodexResetCreditClaimOutcome,
        CodexResetCreditClaimRequest, CodexResetCreditFinishOutcome, CodexResetCreditFinishRequest,
        CodexResetCreditStore, MAX_CODEX_RESET_CREDIT_LEASE_MS,
    };
    use tokio::sync::Notify;

    use super::{
        consume_reset_credit, ResetCreditAccountBinding, ResetCreditAuditContext,
        ResetCreditConsumeRequest, ResetCreditConsumeResult, ResetCreditConsumeServiceError,
        ResetCreditUpstream,
    };
    use crate::codex_status::{
        ResetCreditConsumeUpstreamResult, ResetCreditUpstreamFailure,
        ResetCreditUpstreamFailureKind,
    };

    struct ScriptedStore {
        claims: Mutex<VecDeque<Result<CodexResetCreditClaimOutcome, String>>>,
        finishes: Mutex<VecDeque<Result<CodexResetCreditFinishOutcome, String>>>,
        claim_requests: Mutex<Vec<CodexResetCreditClaimRequest>>,
        finish_requests: Mutex<Vec<CodexResetCreditFinishRequest>>,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl ScriptedStore {
        fn new(claims: Vec<CodexResetCreditClaimOutcome>) -> Self {
            Self {
                claims: Mutex::new(claims.into_iter().map(Ok).collect()),
                finishes: Mutex::new(VecDeque::new()),
                claim_requests: Mutex::new(Vec::new()),
                finish_requests: Mutex::new(Vec::new()),
                events: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn with_claim_error(message: &str) -> Self {
            Self {
                claims: Mutex::new(VecDeque::from([Err(message.to_string())])),
                finishes: Mutex::new(VecDeque::new()),
                claim_requests: Mutex::new(Vec::new()),
                finish_requests: Mutex::new(Vec::new()),
                events: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn push_finish(&self, outcome: Result<CodexResetCreditFinishOutcome, &str>) {
            self.finishes
                .lock()
                .expect("finishes")
                .push_back(outcome.map_err(str::to_string));
        }
    }

    #[async_trait]
    impl CodexResetCreditStore for ScriptedStore {
        async fn claim_codex_reset_credit_attempt(
            &self,
            request: CodexResetCreditClaimRequest,
        ) -> anyhow::Result<CodexResetCreditClaimOutcome> {
            self.events.lock().expect("events").push("claim");
            self.claim_requests
                .lock()
                .expect("claim requests")
                .push(request);
            self.claims
                .lock()
                .expect("claims")
                .pop_front()
                .expect("scripted claim")
                .map_err(anyhow::Error::msg)
        }

        async fn finish_codex_reset_credit_attempt(
            &self,
            request: CodexResetCreditFinishRequest,
        ) -> anyhow::Result<CodexResetCreditFinishOutcome> {
            self.events.lock().expect("events").push("finish");
            self.finish_requests
                .lock()
                .expect("finish requests")
                .push(request.clone());
            match self.finishes.lock().expect("finishes").pop_front() {
                Some(result) => result.map_err(anyhow::Error::msg),
                None => {
                    Ok(CodexResetCreditFinishOutcome::Finished(CodexResetCreditAttemptResult {
                        state: request.state,
                        upstream_request_id: request.upstream_request_id,
                        result_code: request.result_code,
                        windows_reset: request.windows_reset,
                        sanitized_error: request.sanitized_error,
                        finished_at_ms: Some(1000),
                    }))
                },
            }
        }
    }

    struct ScriptedUpstream {
        outcomes:
            Mutex<VecDeque<Result<ResetCreditConsumeUpstreamResult, ResetCreditUpstreamFailure>>>,
        calls: Mutex<Vec<(String, Option<String>)>>,
        refresh_count: Mutex<usize>,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    struct BlockingRefreshUpstream {
        consume_count: AtomicUsize,
        refresh_started: Notify,
        release_refresh: Notify,
    }

    #[async_trait]
    impl ResetCreditUpstream for BlockingRefreshUpstream {
        async fn consume(
            &self,
            _idempotency_key: &str,
            _credit_id: Option<&str>,
        ) -> Result<ResetCreditConsumeUpstreamResult, ResetCreditUpstreamFailure> {
            self.consume_count.fetch_add(1, Ordering::SeqCst);
            Ok(success("reset"))
        }

        async fn refresh_usage_after_success(&self) -> anyhow::Result<()> {
            self.refresh_started.notify_one();
            self.release_refresh.notified().await;
            Ok(())
        }
    }

    impl ScriptedUpstream {
        fn new(
            outcomes: Vec<Result<ResetCreditConsumeUpstreamResult, ResetCreditUpstreamFailure>>,
            events: Arc<Mutex<Vec<&'static str>>>,
        ) -> Self {
            Self {
                outcomes: Mutex::new(outcomes.into()),
                calls: Mutex::new(Vec::new()),
                refresh_count: Mutex::new(0),
                events,
            }
        }
    }

    #[async_trait]
    impl ResetCreditUpstream for ScriptedUpstream {
        async fn consume(
            &self,
            idempotency_key: &str,
            credit_id: Option<&str>,
        ) -> Result<ResetCreditConsumeUpstreamResult, ResetCreditUpstreamFailure> {
            self.events.lock().expect("events").push("upstream");
            self.calls
                .lock()
                .expect("calls")
                .push((idempotency_key.to_string(), credit_id.map(str::to_string)));
            self.outcomes
                .lock()
                .expect("outcomes")
                .pop_front()
                .expect("scripted upstream outcome")
        }

        async fn refresh_usage_after_success(&self) -> anyhow::Result<()> {
            self.events.lock().expect("events").push("refresh");
            *self.refresh_count.lock().expect("refresh count") += 1;
            Ok(())
        }
    }

    fn claimed(token: &str) -> CodexResetCreditClaimOutcome {
        CodexResetCreditClaimOutcome::Claimed {
            claim_token: token.to_string(),
            lease_expires_at_ms: 10_000,
            upstream_attempt_count: 1,
        }
    }

    fn persisted(
        state: CodexResetCreditAttemptState,
        code: Option<&str>,
        windows_reset: Option<i64>,
        error: Option<&str>,
    ) -> CodexResetCreditAttemptResult {
        CodexResetCreditAttemptResult {
            state,
            upstream_request_id: Some("upstream-request-1".to_string()),
            result_code: code.map(str::to_string),
            windows_reset,
            sanitized_error: error.map(str::to_string),
            finished_at_ms: Some(1000),
        }
    }

    fn success(code: &str) -> ResetCreditConsumeUpstreamResult {
        ResetCreditConsumeUpstreamResult {
            code: code.to_string(),
            windows_reset: 2,
            upstream_request_id: Some("upstream-request-1".to_string()),
        }
    }

    fn failure(kind: ResetCreditUpstreamFailureKind) -> ResetCreditUpstreamFailure {
        ResetCreditUpstreamFailure {
            kind,
            upstream_request_id: Some("upstream-request-1".to_string()),
            audit_code: "upstream_http_503".to_string(),
            sanitized_error: "Codex reset-credit upstream returned HTTP 503".to_string(),
        }
    }

    fn request() -> ResetCreditConsumeRequest {
        ResetCreditConsumeRequest::new("idempotency-1".to_string(), Some("credit-1".to_string()))
            .expect("valid request")
    }

    fn binding() -> ResetCreditAccountBinding {
        ResetCreditAccountBinding {
            account_name: "codex-primary".to_string(),
            account_id: Some("account-1".to_string()),
        }
    }

    fn audit() -> ResetCreditAuditContext {
        ResetCreditAuditContext {
            actor_fingerprint: "sha256:actor".to_string(),
            client_ip: Some("127.0.0.1".to_string()),
            request_id: Some("request-1".to_string()),
            trace_id: Some("trace-1".to_string()),
        }
    }

    #[test]
    fn consume_request_rejects_empty_control_and_oversized_identifiers() {
        for key in ["", "   ", "bad\nkey"] {
            assert!(ResetCreditConsumeRequest::new(key.to_string(), None).is_err());
        }
        assert!(ResetCreditConsumeRequest::new("x".repeat(129), None).is_err());
        assert!(
            ResetCreditConsumeRequest::new("valid".to_string(), Some(" \t".to_string())).is_err()
        );
        assert!(ResetCreditConsumeRequest::new("valid".to_string(), Some("x".repeat(257))).is_err());
    }

    #[tokio::test]
    async fn claimed_success_forwards_selected_credit_finishes_then_refreshes() {
        let store = ScriptedStore::new(vec![claimed("claim-1")]);
        let upstream = ScriptedUpstream::new(vec![Ok(success("reset"))], Arc::clone(&store.events));

        let result = consume_reset_credit(&store, &upstream, &binding(), &request(), &audit())
            .await
            .expect("consume result");

        assert_eq!(result, ResetCreditConsumeResult {
            code: "reset".to_string(),
            windows_reset: 2,
            replayed: false,
        });
        assert_eq!(upstream.calls.lock().expect("calls").as_slice(), &[(
            "idempotency-1".to_string(),
            Some("credit-1".to_string())
        )]);
        assert_eq!(
            store.claim_requests.lock().expect("claim requests")[0].lease_duration_ms,
            MAX_CODEX_RESET_CREDIT_LEASE_MS
        );
        let finish = store.finish_requests.lock().expect("finish requests");
        assert_eq!(finish.len(), 1);
        assert_eq!(finish[0].state, CodexResetCreditAttemptState::Completed);
        assert_eq!(finish[0].upstream_request_id.as_deref(), Some("upstream-request-1"));
        assert_eq!(store.events.lock().expect("events").as_slice(), &[
            "claim", "upstream", "finish", "refresh"
        ]);
    }

    #[tokio::test]
    async fn completed_replay_returns_persisted_result_without_upstream_or_refresh() {
        let store = ScriptedStore::new(vec![CodexResetCreditClaimOutcome::Replay(persisted(
            CodexResetCreditAttemptState::Completed,
            Some("reset"),
            Some(2),
            None,
        ))]);
        let upstream = ScriptedUpstream::new(Vec::new(), Arc::clone(&store.events));

        let result = consume_reset_credit(&store, &upstream, &binding(), &request(), &audit())
            .await
            .expect("replayed result");

        assert_eq!(result.code, "reset");
        assert_eq!(result.windows_reset, 2);
        assert!(result.replayed);
        assert!(upstream.calls.lock().expect("calls").is_empty());
        assert_eq!(*upstream.refresh_count.lock().expect("refresh count"), 0);
    }

    #[tokio::test]
    async fn second_call_replays_while_first_call_refreshes_after_durable_completion() {
        let completed =
            persisted(CodexResetCreditAttemptState::Completed, Some("reset"), Some(2), None);
        let store = Arc::new(ScriptedStore::new(vec![
            claimed("claim-1"),
            CodexResetCreditClaimOutcome::Replay(completed),
        ]));
        let upstream = Arc::new(BlockingRefreshUpstream {
            consume_count: AtomicUsize::new(0),
            refresh_started: Notify::new(),
            release_refresh: Notify::new(),
        });
        let first_store = Arc::clone(&store);
        let first_upstream = Arc::clone(&upstream);
        let first = tokio::spawn(async move {
            consume_reset_credit(
                first_store.as_ref(),
                first_upstream.as_ref(),
                &binding(),
                &request(),
                &audit(),
            )
            .await
        });
        upstream.refresh_started.notified().await;

        let second = consume_reset_credit(
            store.as_ref(),
            upstream.as_ref(),
            &binding(),
            &request(),
            &audit(),
        )
        .await
        .expect("completed replay");

        assert!(second.replayed);
        assert_eq!(upstream.consume_count.load(Ordering::SeqCst), 1);
        upstream.release_refresh.notify_one();
        first
            .await
            .expect("first task")
            .expect("first consume result");
    }

    #[tokio::test]
    async fn busy_conflict_and_claim_failure_never_call_upstream() {
        let cases = [
            ScriptedStore::new(vec![CodexResetCreditClaimOutcome::Busy {
                remaining_lease_ms: 1001,
                lease_expires_at_ms: 5000,
                upstream_attempt_count: 1,
            }]),
            ScriptedStore::new(vec![CodexResetCreditClaimOutcome::Conflict]),
            ScriptedStore::with_claim_error("database unavailable"),
        ];

        for store in cases {
            let upstream = ScriptedUpstream::new(Vec::new(), Arc::clone(&store.events));
            let error = consume_reset_credit(&store, &upstream, &binding(), &request(), &audit())
                .await
                .expect_err("service error");
            assert!(upstream.calls.lock().expect("calls").is_empty());
            if matches!(error, ResetCreditConsumeServiceError::Busy { .. }) {
                assert!(matches!(error, ResetCreditConsumeServiceError::Busy {
                    retry_after_seconds: 2,
                    ..
                }));
            }
        }
    }

    #[tokio::test]
    async fn upstream_failures_finish_with_typed_retryable_or_failed_state() {
        for (kind, expected_state) in [
            (ResetCreditUpstreamFailureKind::Retryable, CodexResetCreditAttemptState::Retryable),
            (ResetCreditUpstreamFailureKind::Permanent, CodexResetCreditAttemptState::Failed),
        ] {
            let store = ScriptedStore::new(vec![claimed("claim-1")]);
            let upstream =
                ScriptedUpstream::new(vec![Err(failure(kind))], Arc::clone(&store.events));

            let error = consume_reset_credit(&store, &upstream, &binding(), &request(), &audit())
                .await
                .expect_err("upstream failure");

            assert!(matches!(error, ResetCreditConsumeServiceError::Upstream {
                replayed: false,
                ..
            }));
            let finish = store.finish_requests.lock().expect("finish requests");
            assert_eq!(finish[0].state, expected_state);
            assert_eq!(finish[0].upstream_request_id.as_deref(), Some("upstream-request-1"));
            assert_eq!(finish[0].result_code.as_deref(), Some("upstream_http_503"));
            assert!(!finish[0]
                .sanitized_error
                .as_deref()
                .unwrap_or_default()
                .contains("Bearer"));
        }
    }

    #[tokio::test]
    async fn retry_after_lost_response_reuses_exact_same_idempotency_binding() {
        let store = ScriptedStore::new(vec![claimed("claim-1"), claimed("claim-2")]);
        let upstream = ScriptedUpstream::new(
            vec![
                Err(failure(ResetCreditUpstreamFailureKind::Retryable)),
                Ok(success("already_redeemed")),
            ],
            Arc::clone(&store.events),
        );

        consume_reset_credit(&store, &upstream, &binding(), &request(), &audit())
            .await
            .expect_err("lost response");
        let result = consume_reset_credit(&store, &upstream, &binding(), &request(), &audit())
            .await
            .expect("idempotent retry");

        assert_eq!(result.code, "already_redeemed");
        assert_eq!(upstream.calls.lock().expect("calls").as_slice(), &[
            ("idempotency-1".to_string(), Some("credit-1".to_string())),
            ("idempotency-1".to_string(), Some("credit-1".to_string())),
        ]);
    }

    #[tokio::test]
    async fn lost_claim_and_finish_store_failure_stop_after_one_upstream_call() {
        for finish in [Ok(CodexResetCreditFinishOutcome::LostClaim), Err("database unavailable")] {
            let store = ScriptedStore::new(vec![claimed("claim-1")]);
            store.push_finish(finish);
            let upstream =
                ScriptedUpstream::new(vec![Ok(success("reset"))], Arc::clone(&store.events));

            let error = consume_reset_credit(&store, &upstream, &binding(), &request(), &audit())
                .await
                .expect_err("finish error");

            assert!(matches!(
                error,
                ResetCreditConsumeServiceError::LostClaim
                    | ResetCreditConsumeServiceError::StoreUnavailable
            ));
            assert_eq!(upstream.calls.lock().expect("calls").len(), 1);
            assert_eq!(*upstream.refresh_count.lock().expect("refresh count"), 0);
        }
    }

    #[tokio::test]
    async fn failed_replay_returns_persisted_error_without_upstream() {
        let store = ScriptedStore::new(vec![CodexResetCreditClaimOutcome::Replay(persisted(
            CodexResetCreditAttemptState::Failed,
            Some("upstream_http_400"),
            None,
            Some("Codex reset-credit upstream returned HTTP 400"),
        ))]);
        let upstream = ScriptedUpstream::new(Vec::new(), Arc::clone(&store.events));

        let error = consume_reset_credit(&store, &upstream, &binding(), &request(), &audit())
            .await
            .expect_err("failed replay");

        assert!(matches!(error, ResetCreditConsumeServiceError::Upstream {
            replayed: true,
            retryable: false,
            ..
        }));
        assert!(upstream.calls.lock().expect("calls").is_empty());
    }
}
