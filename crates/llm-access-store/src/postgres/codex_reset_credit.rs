use std::str::FromStr;

use anyhow::Context;
use async_trait::async_trait;
use llm_access_core::store::{
    CodexResetCreditAttemptResult, CodexResetCreditAttemptState, CodexResetCreditClaimOutcome,
    CodexResetCreditClaimRequest, CodexResetCreditFinishOutcome, CodexResetCreditFinishRequest,
    CodexResetCreditStore,
};
use uuid::Uuid;

use super::{PgRow, PostgresControlRepository};

pub(super) const RESET_CREDIT_CLAIM_SQL: &str = r#"
WITH observed_clock AS MATERIALIZED (
    SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint AS observed_at_ms
)
INSERT INTO llm_codex_reset_credit_attempts AS current_attempt (
    idempotency_key,
    account_name,
    account_id,
    credit_id,
    state,
    claim_token,
    lease_expires_at_ms,
    upstream_attempt_count,
    actor_fingerprint,
    client_ip,
    request_id,
    trace_id,
    upstream_request_id,
    result_code,
    windows_reset,
    sanitized_error,
    started_at_ms,
    updated_at_ms,
    finished_at_ms
) SELECT
    $1,
    $2,
    $3,
    $4,
    'processing',
    $5,
    observed_clock.observed_at_ms + $6,
    1,
    $7,
    $8,
    $9,
    $10,
    NULL,
    NULL,
    NULL,
    NULL,
    observed_clock.observed_at_ms,
    observed_clock.observed_at_ms,
    NULL
FROM observed_clock
ON CONFLICT (idempotency_key) DO UPDATE SET
    state = CASE WHEN
        current_attempt.account_name = EXCLUDED.account_name
        AND current_attempt.account_id IS NOT DISTINCT FROM EXCLUDED.account_id
        AND current_attempt.credit_id IS NOT DISTINCT FROM EXCLUDED.credit_id
        AND (
            current_attempt.state = 'retryable'
            OR (
                current_attempt.state = 'processing'
                AND current_attempt.lease_expires_at_ms <= EXCLUDED.updated_at_ms
            )
        )
        THEN 'processing'
        ELSE current_attempt.state
    END,
    claim_token = CASE WHEN
        current_attempt.account_name = EXCLUDED.account_name
        AND current_attempt.account_id IS NOT DISTINCT FROM EXCLUDED.account_id
        AND current_attempt.credit_id IS NOT DISTINCT FROM EXCLUDED.credit_id
        AND (
            current_attempt.state = 'retryable'
            OR (
                current_attempt.state = 'processing'
                AND current_attempt.lease_expires_at_ms <= EXCLUDED.updated_at_ms
            )
        )
        THEN EXCLUDED.claim_token
        ELSE current_attempt.claim_token
    END,
    lease_expires_at_ms = CASE WHEN
        current_attempt.account_name = EXCLUDED.account_name
        AND current_attempt.account_id IS NOT DISTINCT FROM EXCLUDED.account_id
        AND current_attempt.credit_id IS NOT DISTINCT FROM EXCLUDED.credit_id
        AND (
            current_attempt.state = 'retryable'
            OR (
                current_attempt.state = 'processing'
                AND current_attempt.lease_expires_at_ms <= EXCLUDED.updated_at_ms
            )
        )
        THEN EXCLUDED.lease_expires_at_ms
        ELSE current_attempt.lease_expires_at_ms
    END,
    upstream_attempt_count = CASE WHEN
        current_attempt.account_name = EXCLUDED.account_name
        AND current_attempt.account_id IS NOT DISTINCT FROM EXCLUDED.account_id
        AND current_attempt.credit_id IS NOT DISTINCT FROM EXCLUDED.credit_id
        AND (
            current_attempt.state = 'retryable'
            OR (
                current_attempt.state = 'processing'
                AND current_attempt.lease_expires_at_ms <= EXCLUDED.updated_at_ms
            )
        )
        THEN current_attempt.upstream_attempt_count + 1
        ELSE current_attempt.upstream_attempt_count
    END,
    actor_fingerprint = CASE WHEN
        current_attempt.account_name = EXCLUDED.account_name
        AND current_attempt.account_id IS NOT DISTINCT FROM EXCLUDED.account_id
        AND current_attempt.credit_id IS NOT DISTINCT FROM EXCLUDED.credit_id
        AND (
            current_attempt.state = 'retryable'
            OR (
                current_attempt.state = 'processing'
                AND current_attempt.lease_expires_at_ms <= EXCLUDED.updated_at_ms
            )
        )
        THEN EXCLUDED.actor_fingerprint
        ELSE current_attempt.actor_fingerprint
    END,
    client_ip = CASE WHEN
        current_attempt.account_name = EXCLUDED.account_name
        AND current_attempt.account_id IS NOT DISTINCT FROM EXCLUDED.account_id
        AND current_attempt.credit_id IS NOT DISTINCT FROM EXCLUDED.credit_id
        AND (
            current_attempt.state = 'retryable'
            OR (
                current_attempt.state = 'processing'
                AND current_attempt.lease_expires_at_ms <= EXCLUDED.updated_at_ms
            )
        )
        THEN EXCLUDED.client_ip
        ELSE current_attempt.client_ip
    END,
    request_id = CASE WHEN
        current_attempt.account_name = EXCLUDED.account_name
        AND current_attempt.account_id IS NOT DISTINCT FROM EXCLUDED.account_id
        AND current_attempt.credit_id IS NOT DISTINCT FROM EXCLUDED.credit_id
        AND (
            current_attempt.state = 'retryable'
            OR (
                current_attempt.state = 'processing'
                AND current_attempt.lease_expires_at_ms <= EXCLUDED.updated_at_ms
            )
        )
        THEN EXCLUDED.request_id
        ELSE current_attempt.request_id
    END,
    trace_id = CASE WHEN
        current_attempt.account_name = EXCLUDED.account_name
        AND current_attempt.account_id IS NOT DISTINCT FROM EXCLUDED.account_id
        AND current_attempt.credit_id IS NOT DISTINCT FROM EXCLUDED.credit_id
        AND (
            current_attempt.state = 'retryable'
            OR (
                current_attempt.state = 'processing'
                AND current_attempt.lease_expires_at_ms <= EXCLUDED.updated_at_ms
            )
        )
        THEN EXCLUDED.trace_id
        ELSE current_attempt.trace_id
    END,
    upstream_request_id = CASE WHEN
        current_attempt.account_name = EXCLUDED.account_name
        AND current_attempt.account_id IS NOT DISTINCT FROM EXCLUDED.account_id
        AND current_attempt.credit_id IS NOT DISTINCT FROM EXCLUDED.credit_id
        AND (
            current_attempt.state = 'retryable'
            OR (
                current_attempt.state = 'processing'
                AND current_attempt.lease_expires_at_ms <= EXCLUDED.updated_at_ms
            )
        )
        THEN NULL
        ELSE current_attempt.upstream_request_id
    END,
    result_code = CASE WHEN
        current_attempt.account_name = EXCLUDED.account_name
        AND current_attempt.account_id IS NOT DISTINCT FROM EXCLUDED.account_id
        AND current_attempt.credit_id IS NOT DISTINCT FROM EXCLUDED.credit_id
        AND (
            current_attempt.state = 'retryable'
            OR (
                current_attempt.state = 'processing'
                AND current_attempt.lease_expires_at_ms <= EXCLUDED.updated_at_ms
            )
        )
        THEN NULL
        ELSE current_attempt.result_code
    END,
    windows_reset = CASE WHEN
        current_attempt.account_name = EXCLUDED.account_name
        AND current_attempt.account_id IS NOT DISTINCT FROM EXCLUDED.account_id
        AND current_attempt.credit_id IS NOT DISTINCT FROM EXCLUDED.credit_id
        AND (
            current_attempt.state = 'retryable'
            OR (
                current_attempt.state = 'processing'
                AND current_attempt.lease_expires_at_ms <= EXCLUDED.updated_at_ms
            )
        )
        THEN NULL
        ELSE current_attempt.windows_reset
    END,
    sanitized_error = CASE WHEN
        current_attempt.account_name = EXCLUDED.account_name
        AND current_attempt.account_id IS NOT DISTINCT FROM EXCLUDED.account_id
        AND current_attempt.credit_id IS NOT DISTINCT FROM EXCLUDED.credit_id
        AND (
            current_attempt.state = 'retryable'
            OR (
                current_attempt.state = 'processing'
                AND current_attempt.lease_expires_at_ms <= EXCLUDED.updated_at_ms
            )
        )
        THEN NULL
        ELSE current_attempt.sanitized_error
    END,
    updated_at_ms = CASE WHEN
        current_attempt.account_name = EXCLUDED.account_name
        AND current_attempt.account_id IS NOT DISTINCT FROM EXCLUDED.account_id
        AND current_attempt.credit_id IS NOT DISTINCT FROM EXCLUDED.credit_id
        AND (
            current_attempt.state = 'retryable'
            OR (
                current_attempt.state = 'processing'
                AND current_attempt.lease_expires_at_ms <= EXCLUDED.updated_at_ms
            )
        )
        THEN EXCLUDED.updated_at_ms
        ELSE current_attempt.updated_at_ms
    END,
    finished_at_ms = CASE WHEN
        current_attempt.account_name = EXCLUDED.account_name
        AND current_attempt.account_id IS NOT DISTINCT FROM EXCLUDED.account_id
        AND current_attempt.credit_id IS NOT DISTINCT FROM EXCLUDED.credit_id
        AND (
            current_attempt.state = 'retryable'
            OR (
                current_attempt.state = 'processing'
                AND current_attempt.lease_expires_at_ms <= EXCLUDED.updated_at_ms
            )
        )
        THEN NULL
        ELSE current_attempt.finished_at_ms
    END
RETURNING
    account_name,
    account_id,
    credit_id,
    state,
    claim_token,
    lease_expires_at_ms,
    upstream_attempt_count,
    upstream_request_id,
    result_code,
    windows_reset,
    sanitized_error,
    finished_at_ms,
    (SELECT observed_at_ms FROM observed_clock) AS observed_at_ms,
    (
        state = 'processing'
        AND claim_token = $5
        AND lease_expires_at_ms = (SELECT observed_at_ms FROM observed_clock) + $6
        AND updated_at_ms = (SELECT observed_at_ms FROM observed_clock)
    ) AS acquired
"#;

pub(super) const RESET_CREDIT_FINISH_SQL: &str = r#"
WITH observed_clock AS MATERIALIZED (
    SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint AS observed_at_ms
)
UPDATE llm_codex_reset_credit_attempts AS current_attempt
SET
    state = $3,
    upstream_request_id = $4,
    result_code = $5,
    windows_reset = $6,
    sanitized_error = $7,
    updated_at_ms = observed_clock.observed_at_ms,
    finished_at_ms = observed_clock.observed_at_ms
FROM observed_clock
WHERE current_attempt.idempotency_key = $1
  AND current_attempt.claim_token = $2
  AND current_attempt.state = 'processing'
RETURNING
    current_attempt.state,
    current_attempt.upstream_request_id,
    current_attempt.result_code,
    current_attempt.windows_reset,
    current_attempt.sanitized_error,
    current_attempt.finished_at_ms
"#;

struct ResetCreditClaimRow {
    account_name: String,
    account_id: Option<String>,
    credit_id: Option<String>,
    state: CodexResetCreditAttemptState,
    claim_token: String,
    lease_expires_at_ms: i64,
    observed_at_ms: i64,
    upstream_attempt_count: u64,
    result: CodexResetCreditAttemptResult,
    acquired: bool,
}

impl ResetCreditClaimRow {
    fn decode(row: PgRow) -> anyhow::Result<Self> {
        let state = decode_state(&row)?;
        let upstream_attempt_count = decode_attempt_count(&row)?;
        let result = decode_result(&row, state);
        Ok(Self {
            account_name: row.get("account_name"),
            account_id: row.get("account_id"),
            credit_id: row.get("credit_id"),
            state,
            claim_token: row.get("claim_token"),
            lease_expires_at_ms: row.get("lease_expires_at_ms"),
            observed_at_ms: row.get("observed_at_ms"),
            upstream_attempt_count,
            result,
            acquired: row.get("acquired"),
        })
    }

    fn into_outcome(
        self,
        request: &CodexResetCreditClaimRequest,
    ) -> anyhow::Result<CodexResetCreditClaimOutcome> {
        if self.account_name != request.account_name
            || self.account_id != request.account_id
            || self.credit_id != request.credit_id
        {
            return Ok(CodexResetCreditClaimOutcome::Conflict);
        }
        if self.acquired {
            anyhow::ensure!(
                self.state == CodexResetCreditAttemptState::Processing,
                "acquired reset-credit claim is not processing"
            );
            return Ok(CodexResetCreditClaimOutcome::Claimed {
                claim_token: self.claim_token,
                lease_expires_at_ms: self.lease_expires_at_ms,
                upstream_attempt_count: self.upstream_attempt_count,
            });
        }
        if self.state.is_terminal() {
            return Ok(CodexResetCreditClaimOutcome::Replay(self.result));
        }
        if self.state == CodexResetCreditAttemptState::Processing {
            return Ok(CodexResetCreditClaimOutcome::Busy {
                remaining_lease_ms: self
                    .lease_expires_at_ms
                    .saturating_sub(self.observed_at_ms)
                    .max(0) as u64,
                lease_expires_at_ms: self.lease_expires_at_ms,
                upstream_attempt_count: self.upstream_attempt_count,
            });
        }
        anyhow::bail!("retryable reset-credit row was not reclaimed")
    }
}

fn decode_state(row: &PgRow) -> anyhow::Result<CodexResetCreditAttemptState> {
    let state: String = row.get("state");
    CodexResetCreditAttemptState::from_str(&state)
}

fn decode_attempt_count(row: &PgRow) -> anyhow::Result<u64> {
    let attempt_count: i64 = row.get("upstream_attempt_count");
    u64::try_from(attempt_count).context("decode positive reset-credit upstream attempt count")
}

fn decode_result(
    row: &PgRow,
    state: CodexResetCreditAttemptState,
) -> CodexResetCreditAttemptResult {
    CodexResetCreditAttemptResult {
        state,
        upstream_request_id: row.get("upstream_request_id"),
        result_code: row.get("result_code"),
        windows_reset: row.get("windows_reset"),
        sanitized_error: row.get("sanitized_error"),
        finished_at_ms: row.get("finished_at_ms"),
    }
}

fn finish_outcome_from_result(
    result: Option<CodexResetCreditAttemptResult>,
) -> CodexResetCreditFinishOutcome {
    match result {
        Some(result) => CodexResetCreditFinishOutcome::Finished(result),
        None => CodexResetCreditFinishOutcome::LostClaim,
    }
}

#[async_trait]
impl CodexResetCreditStore for PostgresControlRepository {
    async fn claim_codex_reset_credit_attempt(
        &self,
        request: CodexResetCreditClaimRequest,
    ) -> anyhow::Result<CodexResetCreditClaimOutcome> {
        request.validate()?;
        self.ensure_connection_alive()?;
        let claim_token = Uuid::new_v4().to_string();
        let row = self
            .client
            .query_one(RESET_CREDIT_CLAIM_SQL, &[
                &request.idempotency_key,
                &request.account_name,
                &request.account_id,
                &request.credit_id,
                &claim_token,
                &request.lease_duration_ms,
                &request.actor_fingerprint,
                &request.client_ip,
                &request.request_id,
                &request.trace_id,
            ])
            .await
            .context("claim Codex reset-credit attempt")?;
        ResetCreditClaimRow::decode(row)?.into_outcome(&request)
    }

    async fn finish_codex_reset_credit_attempt(
        &self,
        request: CodexResetCreditFinishRequest,
    ) -> anyhow::Result<CodexResetCreditFinishOutcome> {
        request.validate()?;
        self.ensure_connection_alive()?;
        let row = self
            .client
            .query_opt(RESET_CREDIT_FINISH_SQL, &[
                &request.idempotency_key,
                &request.claim_token,
                &request.state.as_str(),
                &request.upstream_request_id,
                &request.result_code,
                &request.windows_reset,
                &request.sanitized_error,
            ])
            .await
            .context("finish Codex reset-credit attempt")?;
        let result = row
            .map(|row| -> anyhow::Result<CodexResetCreditAttemptResult> {
                let state = decode_state(&row)?;
                Ok(decode_result(&row, state))
            })
            .transpose()?;
        Ok(finish_outcome_from_result(result))
    }
}

#[cfg(test)]
mod tests {
    use llm_access_core::store::{
        CodexResetCreditAttemptResult, CodexResetCreditAttemptState, CodexResetCreditClaimOutcome,
        CodexResetCreditClaimRequest, CodexResetCreditFinishOutcome,
    };

    use super::{
        finish_outcome_from_result, ResetCreditClaimRow, RESET_CREDIT_CLAIM_SQL,
        RESET_CREDIT_FINISH_SQL,
    };

    const RESET_CREDIT_MIGRATION_SQL: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../llm-access-migrations/migrations/postgres/0046_codex_reset_credit_attempts.sql"
    ));

    fn request(account_name: &str, credit_id: Option<&str>) -> CodexResetCreditClaimRequest {
        CodexResetCreditClaimRequest {
            idempotency_key: "attempt-1".to_string(),
            account_name: account_name.to_string(),
            account_id: Some("account-1".to_string()),
            credit_id: credit_id.map(str::to_string),
            actor_fingerprint: "sha256:actor".to_string(),
            client_ip: None,
            request_id: None,
            trace_id: None,
            lease_duration_ms: 100,
        }
    }

    fn row(
        state: CodexResetCreditAttemptState,
        acquired: bool,
        lease_expires_at_ms: i64,
        observed_at_ms: i64,
    ) -> ResetCreditClaimRow {
        ResetCreditClaimRow {
            account_name: "codex-primary".to_string(),
            account_id: Some("account-1".to_string()),
            credit_id: Some("credit-1".to_string()),
            state,
            claim_token: "claim-1".to_string(),
            lease_expires_at_ms,
            observed_at_ms,
            upstream_attempt_count: 2,
            result: CodexResetCreditAttemptResult {
                state,
                upstream_request_id: Some("upstream-1".to_string()),
                result_code: Some("success".to_string()),
                windows_reset: Some(2),
                sanitized_error: None,
                finished_at_ms: (state != CodexResetCreditAttemptState::Processing)
                    .then_some(1_010),
            },
            acquired,
        }
    }

    fn takeover_row(claim_token: &str, lease_expires_at_ms: i64) -> ResetCreditClaimRow {
        let mut row = row(
            CodexResetCreditAttemptState::Processing,
            true,
            lease_expires_at_ms,
            lease_expires_at_ms - 100,
        );
        row.claim_token = claim_token.to_string();
        row.upstream_attempt_count = 2;
        row
    }

    #[test]
    fn claim_sql_uses_one_conflict_statement_and_conditional_takeover() {
        assert!(RESET_CREDIT_CLAIM_SQL.contains("ON CONFLICT (idempotency_key) DO UPDATE"));
        assert!(RESET_CREDIT_CLAIM_SQL.contains("state = 'retryable'"));
        assert!(RESET_CREDIT_CLAIM_SQL.contains("lease_expires_at_ms <= EXCLUDED.updated_at_ms"));
        assert!(RESET_CREDIT_CLAIM_SQL.contains("upstream_attempt_count + 1"));
        assert!(RESET_CREDIT_CLAIM_SQL.contains("account_id IS NOT DISTINCT FROM"));
        assert!(RESET_CREDIT_CLAIM_SQL.contains("credit_id IS NOT DISTINCT FROM"));
    }

    #[test]
    fn claim_sql_derives_lease_and_observation_from_one_database_clock() {
        assert_eq!(RESET_CREDIT_CLAIM_SQL.matches("clock_timestamp()").count(), 1);
        assert!(RESET_CREDIT_CLAIM_SQL.contains("WITH observed_clock AS"));
        assert!(RESET_CREDIT_CLAIM_SQL.contains("observed_clock.observed_at_ms + $6"));
        assert!(RESET_CREDIT_CLAIM_SQL
            .contains("current_attempt.lease_expires_at_ms <= EXCLUDED.updated_at_ms"));
        assert!(RESET_CREDIT_CLAIM_SQL
            .contains("(SELECT observed_at_ms FROM observed_clock) AS observed_at_ms"));
        assert!(!RESET_CREDIT_CLAIM_SQL.contains("lease_expires_at_ms <= $9"));
    }

    #[test]
    fn migration_primary_key_and_single_upsert_serialize_claim_ownership() {
        assert!(RESET_CREDIT_MIGRATION_SQL.contains("idempotency_key TEXT PRIMARY KEY"));
        assert_eq!(
            RESET_CREDIT_CLAIM_SQL
                .matches("ON CONFLICT (idempotency_key) DO UPDATE")
                .count(),
            1
        );
        assert_eq!(
            RESET_CREDIT_CLAIM_SQL
                .matches("INSERT INTO llm_codex_reset_credit_attempts")
                .count(),
            1
        );
    }

    #[test]
    fn finish_sql_is_guarded_by_key_token_and_processing_state() {
        assert!(RESET_CREDIT_FINISH_SQL.contains("idempotency_key = $1"));
        assert!(RESET_CREDIT_FINISH_SQL.contains("claim_token = $2"));
        assert!(RESET_CREDIT_FINISH_SQL.contains("state = 'processing'"));
        assert!(RESET_CREDIT_FINISH_SQL.contains("RETURNING"));
    }

    #[test]
    fn finish_sql_derives_updated_and_finished_times_from_one_database_clock() {
        assert_eq!(RESET_CREDIT_FINISH_SQL.matches("clock_timestamp()").count(), 1);
        assert!(RESET_CREDIT_FINISH_SQL.contains("WITH observed_clock AS"));
        assert!(RESET_CREDIT_FINISH_SQL.contains("updated_at_ms = observed_clock.observed_at_ms"));
        assert!(RESET_CREDIT_FINISH_SQL.contains("finished_at_ms = observed_clock.observed_at_ms"));
        assert!(!RESET_CREDIT_FINISH_SQL.contains("updated_at_ms = $8"));
        assert!(!RESET_CREDIT_FINISH_SQL.contains("finished_at_ms = $8"));
    }

    #[test]
    fn acquired_row_returns_the_new_owner_and_attempt_number() {
        let outcome = row(CodexResetCreditAttemptState::Processing, true, 1_100, 1_000)
            .into_outcome(&request("codex-primary", Some("credit-1")))
            .expect("classify acquired row");

        assert_eq!(outcome, CodexResetCreditClaimOutcome::Claimed {
            claim_token: "claim-1".to_string(),
            lease_expires_at_ms: 1_100,
            upstream_attempt_count: 2,
        });
    }

    #[test]
    fn expired_processing_takeover_returning_row_is_claimed_by_new_owner() {
        let old_claim_token = "claim-old";
        let new_claim_token = "claim-after-expiry";
        let returned_row = takeover_row(new_claim_token, 1_200);
        assert_ne!(returned_row.claim_token, old_claim_token);
        assert!(returned_row.acquired);
        assert_eq!(returned_row.state, CodexResetCreditAttemptState::Processing);

        let outcome = returned_row
            .into_outcome(&request("codex-primary", Some("credit-1")))
            .expect("classify expired processing takeover row");
        assert_eq!(outcome, CodexResetCreditClaimOutcome::Claimed {
            claim_token: new_claim_token.to_string(),
            lease_expires_at_ms: 1_200,
            upstream_attempt_count: 2,
        });
    }

    #[test]
    fn retryable_takeover_returning_row_is_claimed_by_new_owner() {
        let old_claim_token = "claim-retryable";
        let new_claim_token = "claim-after-retryable";
        let returned_row = takeover_row(new_claim_token, 1_150);
        assert_ne!(returned_row.claim_token, old_claim_token);
        assert!(returned_row.acquired);
        assert_eq!(returned_row.state, CodexResetCreditAttemptState::Processing);

        let outcome = returned_row
            .into_outcome(&request("codex-primary", Some("credit-1")))
            .expect("classify retryable takeover row");
        assert_eq!(outcome, CodexResetCreditClaimOutcome::Claimed {
            claim_token: new_claim_token.to_string(),
            lease_expires_at_ms: 1_150,
            upstream_attempt_count: 2,
        });
    }

    #[test]
    fn retryable_row_without_acquisition_is_an_invariant_error() {
        let error = row(CodexResetCreditAttemptState::Retryable, false, 1_100, 1_050)
            .into_outcome(&request("codex-primary", Some("credit-1")))
            .expect_err("retryable row must have been atomically reclaimed");

        assert!(error
            .to_string()
            .contains("retryable reset-credit row was not reclaimed"));
    }

    #[test]
    fn terminal_row_replays_only_for_the_same_binding() {
        let replay = row(CodexResetCreditAttemptState::Completed, false, 1_100, 1_200)
            .into_outcome(&request("codex-primary", Some("credit-1")))
            .expect("classify terminal row");
        assert!(matches!(
            replay,
            CodexResetCreditClaimOutcome::Replay(ref result)
                if result.state == CodexResetCreditAttemptState::Completed
                    && result.result_code.as_deref() == Some("success")
                    && result.windows_reset == Some(2)
        ));

        let conflict = row(CodexResetCreditAttemptState::Completed, false, 1_100, 1_200)
            .into_outcome(&request("codex-other", Some("credit-1")))
            .expect("classify conflicting row");
        assert_eq!(conflict, CodexResetCreditClaimOutcome::Conflict);
    }

    #[test]
    fn busy_remaining_lease_uses_sql_observed_time_and_never_wraps() {
        let busy = row(CodexResetCreditAttemptState::Processing, false, 1_100, 1_040)
            .into_outcome(&request("codex-primary", Some("credit-1")))
            .expect("classify live busy row");
        assert!(matches!(busy, CodexResetCreditClaimOutcome::Busy {
            remaining_lease_ms: 60,
            ..
        }));

        let expired = row(CodexResetCreditAttemptState::Processing, false, 1_100, 1_200)
            .into_outcome(&request("codex-primary", Some("credit-1")))
            .expect("classify expired observed row");
        assert!(matches!(expired, CodexResetCreditClaimOutcome::Busy {
            remaining_lease_ms: 0,
            ..
        }));
    }

    #[test]
    fn missing_finish_row_maps_to_lost_claim() {
        assert_eq!(finish_outcome_from_result(None), CodexResetCreditFinishOutcome::LostClaim);
    }

    #[test]
    fn decoded_terminal_finish_row_maps_to_finished() {
        let result = row(CodexResetCreditAttemptState::Completed, false, 1_100, 1_200).result;

        assert_eq!(
            finish_outcome_from_result(Some(result.clone())),
            CodexResetCreditFinishOutcome::Finished(result)
        );
    }
}
