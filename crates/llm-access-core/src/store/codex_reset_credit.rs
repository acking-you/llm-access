//! Durable claim/replay contract for the scarce Codex reset-credit action.

use std::str::FromStr;

/// Longest reset-credit ownership lease accepted by the store.
pub const MAX_CODEX_RESET_CREDIT_LEASE_MS: i64 = 5 * 60 * 1_000;

/// Maximum caller-provided reset-credit idempotency-key size.
pub const CODEX_RESET_CREDIT_IDEMPOTENCY_KEY_MAX_BYTES: usize = 128;
/// Maximum caller-provided reset-credit credit-id size.
pub const CODEX_RESET_CREDIT_CREDIT_ID_MAX_BYTES: usize = 256;

const ACCOUNT_NAME_MAX_BYTES: usize = 256;
const IDENTIFIER_MAX_BYTES: usize = 256;
const ACTOR_FINGERPRINT_MAX_BYTES: usize = 256;
const CLIENT_IP_MAX_BYTES: usize = 64;
const CLAIM_TOKEN_MAX_BYTES: usize = 128;
const RESULT_CODE_MAX_BYTES: usize = 128;
const SANITIZED_ERROR_MAX_BYTES: usize = 2_048;

/// Persisted reset-credit attempt state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodexResetCreditAttemptState {
    /// One owner currently holds the lease and may call upstream.
    Processing,
    /// Upstream completed and the saved result must be replayed.
    Completed,
    /// The prior owner released the attempt for another upstream try.
    Retryable,
    /// The attempt failed permanently and the saved error must be replayed.
    Failed,
}

impl CodexResetCreditAttemptState {
    /// Canonical Postgres representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Processing => "processing",
            Self::Completed => "completed",
            Self::Retryable => "retryable",
            Self::Failed => "failed",
        }
    }

    /// Whether this state must be replayed without another upstream request.
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed)
    }

    /// Whether this state is valid when finishing an active claim.
    pub const fn is_finish_state(self) -> bool {
        !matches!(self, Self::Processing)
    }
}

impl FromStr for CodexResetCreditAttemptState {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "processing" => Ok(Self::Processing),
            "completed" => Ok(Self::Completed),
            "retryable" => Ok(Self::Retryable),
            "failed" => Ok(Self::Failed),
            _ => anyhow::bail!("unknown Codex reset-credit attempt state `{value}`"),
        }
    }
}

/// Metadata required to atomically claim one logical reset-credit action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexResetCreditClaimRequest {
    /// Caller-owned key reused for every retry of the same logical action.
    pub idempotency_key: String,
    /// Stable local account name selected for consumption.
    pub account_name: String,
    /// Optional upstream account identity.
    pub account_id: Option<String>,
    /// Optional specifically selected upstream credit identity.
    pub credit_id: Option<String>,
    /// Non-secret digest identifying the authenticated admin actor.
    pub actor_fingerprint: String,
    /// Sanitized client address used for audit attribution.
    pub client_ip: Option<String>,
    /// Local request identifier.
    pub request_id: Option<String>,
    /// Distributed trace identifier.
    pub trace_id: Option<String>,
    /// Positive ownership lease duration in milliseconds.
    pub lease_duration_ms: i64,
}

impl CodexResetCreditClaimRequest {
    /// Validate bounded identifiers and lease arithmetic before touching
    /// storage.
    pub fn validate(&self) -> anyhow::Result<()> {
        validate_external_identifier(
            "idempotency_key",
            &self.idempotency_key,
            CODEX_RESET_CREDIT_IDEMPOTENCY_KEY_MAX_BYTES,
        )?;
        validate_required("account_name", &self.account_name, ACCOUNT_NAME_MAX_BYTES)?;
        validate_optional("account_id", self.account_id.as_deref(), IDENTIFIER_MAX_BYTES)?;
        if let Some(credit_id) = self.credit_id.as_deref() {
            validate_external_identifier(
                "credit_id",
                credit_id,
                CODEX_RESET_CREDIT_CREDIT_ID_MAX_BYTES,
            )?;
        }
        validate_required(
            "actor_fingerprint",
            &self.actor_fingerprint,
            ACTOR_FINGERPRINT_MAX_BYTES,
        )?;
        validate_optional("client_ip", self.client_ip.as_deref(), CLIENT_IP_MAX_BYTES)?;
        validate_optional("request_id", self.request_id.as_deref(), IDENTIFIER_MAX_BYTES)?;
        validate_optional("trace_id", self.trace_id.as_deref(), IDENTIFIER_MAX_BYTES)?;
        anyhow::ensure!(
            (1..=MAX_CODEX_RESET_CREDIT_LEASE_MS).contains(&self.lease_duration_ms),
            "lease_duration_ms must be between 1 and {MAX_CODEX_RESET_CREDIT_LEASE_MS}"
        );
        Ok(())
    }
}

/// Result fields persisted for terminal replay or a retryable finish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexResetCreditAttemptResult {
    /// Persisted result state.
    pub state: CodexResetCreditAttemptState,
    /// Optional request id returned by upstream.
    pub upstream_request_id: Option<String>,
    /// Stable upstream result code.
    pub result_code: Option<String>,
    /// Number of rate-limit windows reset by upstream.
    pub windows_reset: Option<i64>,
    /// Bounded, secret-free failure summary.
    pub sanitized_error: Option<String>,
    /// UTC Unix finish time in milliseconds.
    pub finished_at_ms: Option<i64>,
}

/// Outcome of atomically claiming one idempotency key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodexResetCreditClaimOutcome {
    /// This caller owns the returned lease and may issue one upstream request.
    Claimed {
        /// Opaque owner token required by `finish_codex_reset_credit_attempt`.
        claim_token: String,
        /// Absolute UTC lease deadline in milliseconds.
        lease_expires_at_ms: i64,
        /// Monotonic upstream attempt number, starting at one.
        upstream_attempt_count: u64,
    },
    /// A terminal result already exists and must be returned without upstream
    /// IO.
    Replay(CodexResetCreditAttemptResult),
    /// A live owner already holds the idempotency key.
    Busy {
        /// Milliseconds remaining on the current ownership lease.
        remaining_lease_ms: u64,
        /// Absolute UTC lease deadline in milliseconds.
        lease_expires_at_ms: i64,
        /// Current upstream attempt number.
        upstream_attempt_count: u64,
    },
    /// The key is already bound to a different account or credit identity.
    Conflict,
}

/// Compare-and-set payload for completing or releasing an owned claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexResetCreditFinishRequest {
    /// Caller-owned logical action key.
    pub idempotency_key: String,
    /// Opaque token returned by the successful claim.
    pub claim_token: String,
    /// Completed, retryable, or permanently failed result state.
    pub state: CodexResetCreditAttemptState,
    /// Optional request id returned by upstream.
    pub upstream_request_id: Option<String>,
    /// Stable upstream result code.
    pub result_code: Option<String>,
    /// Number of rate-limit windows reset by upstream.
    pub windows_reset: Option<i64>,
    /// Bounded, secret-free failure summary.
    pub sanitized_error: Option<String>,
}

impl CodexResetCreditFinishRequest {
    /// Validate the owner token and bounded replay fields.
    pub fn validate(&self) -> anyhow::Result<()> {
        validate_external_identifier(
            "idempotency_key",
            &self.idempotency_key,
            CODEX_RESET_CREDIT_IDEMPOTENCY_KEY_MAX_BYTES,
        )?;
        validate_required("claim_token", &self.claim_token, CLAIM_TOKEN_MAX_BYTES)?;
        anyhow::ensure!(
            self.state.is_finish_state(),
            "processing is not a valid reset-credit finish state"
        );
        validate_optional(
            "upstream_request_id",
            self.upstream_request_id.as_deref(),
            IDENTIFIER_MAX_BYTES,
        )?;
        validate_optional("result_code", self.result_code.as_deref(), RESULT_CODE_MAX_BYTES)?;
        if let Some(windows_reset) = self.windows_reset {
            anyhow::ensure!(windows_reset >= 0, "windows_reset must be non-negative");
        }
        validate_optional(
            "sanitized_error",
            self.sanitized_error.as_deref(),
            SANITIZED_ERROR_MAX_BYTES,
        )?;
        Ok(())
    }
}

/// Result of finishing an owned claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodexResetCreditFinishOutcome {
    /// The compare-and-set succeeded and persisted this replayable result.
    Finished(CodexResetCreditAttemptResult),
    /// The key is missing, no longer processing, or owned by a newer token.
    LostClaim,
}

fn validate_required(name: &str, value: &str, max_bytes: usize) -> anyhow::Result<()> {
    anyhow::ensure!(!value.trim().is_empty(), "{name} must not be empty");
    anyhow::ensure!(value.len() <= max_bytes, "{name} must not exceed {max_bytes} bytes");
    Ok(())
}

fn validate_optional(name: &str, value: Option<&str>, max_bytes: usize) -> anyhow::Result<()> {
    if let Some(value) = value {
        validate_required(name, value, max_bytes)?;
    }
    Ok(())
}

fn validate_external_identifier(name: &str, value: &str, max_bytes: usize) -> anyhow::Result<()> {
    validate_required(name, value, max_bytes)?;
    anyhow::ensure!(
        !value.chars().any(char::is_control),
        "{name} must not contain control characters"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        CodexResetCreditAttemptState, CodexResetCreditClaimRequest, CodexResetCreditFinishRequest,
        MAX_CODEX_RESET_CREDIT_LEASE_MS,
    };

    fn valid_claim_request() -> CodexResetCreditClaimRequest {
        CodexResetCreditClaimRequest {
            idempotency_key: "reset-attempt-1".to_string(),
            account_name: "codex-primary".to_string(),
            account_id: Some("account-1".to_string()),
            credit_id: Some("credit-1".to_string()),
            actor_fingerprint: "sha256:actor".to_string(),
            client_ip: Some("127.0.0.1".to_string()),
            request_id: Some("request-1".to_string()),
            trace_id: Some("trace-1".to_string()),
            lease_duration_ms: 30_000,
        }
    }

    #[test]
    fn claim_request_accepts_bounded_non_empty_identifiers_and_positive_lease() {
        valid_claim_request()
            .validate()
            .expect("valid claim request");
    }

    #[test]
    fn claim_request_rejects_empty_identity_and_invalid_lease() {
        for mutate in [
            |request: &mut CodexResetCreditClaimRequest| request.idempotency_key.clear(),
            |request: &mut CodexResetCreditClaimRequest| request.account_name = "  ".to_string(),
            |request: &mut CodexResetCreditClaimRequest| request.actor_fingerprint.clear(),
        ] {
            let mut request = valid_claim_request();
            mutate(&mut request);
            assert!(request.validate().is_err());
        }

        let mut request = valid_claim_request();
        request.lease_duration_ms = 0;
        assert!(request.validate().is_err());

        request.lease_duration_ms = MAX_CODEX_RESET_CREDIT_LEASE_MS + 1;
        assert!(request.validate().is_err());
    }

    #[test]
    fn claim_request_rejects_oversized_optional_identifiers() {
        let mut request = valid_claim_request();
        request.credit_id = Some("x".repeat(257));
        assert!(request.validate().is_err());

        let mut request = valid_claim_request();
        request.request_id = Some("x".repeat(257));
        assert!(request.validate().is_err());
    }

    #[test]
    fn reset_credit_external_identifiers_reject_control_characters() {
        let mut request = valid_claim_request();
        request.idempotency_key = "reset\nrequest".to_string();
        assert!(request.validate().is_err());

        let mut request = valid_claim_request();
        request.credit_id = Some("credit\u{7f}".to_string());
        assert!(request.validate().is_err());

        let finish = CodexResetCreditFinishRequest {
            idempotency_key: "reset\trequest".to_string(),
            claim_token: "claim-1".to_string(),
            state: CodexResetCreditAttemptState::Completed,
            upstream_request_id: None,
            result_code: Some("reset".to_string()),
            windows_reset: Some(1),
            sanitized_error: None,
        };
        assert!(finish.validate().is_err());
    }

    #[test]
    fn request_contracts_do_not_accept_caller_wall_clock_timestamps() {
        let source = include_str!("codex_reset_credit.rs");
        let claim_body = source
            .split_once("pub struct CodexResetCreditClaimRequest {")
            .expect("claim request declaration")
            .1
            .split_once("\n}\n\nimpl CodexResetCreditClaimRequest")
            .expect("claim request body")
            .0;
        let finish_body = source
            .split_once("pub struct CodexResetCreditFinishRequest {")
            .expect("finish request declaration")
            .1
            .split_once("\n}\n\nimpl CodexResetCreditFinishRequest")
            .expect("finish request body")
            .0;

        assert!(!claim_body.contains("claimed_at_ms"));
        assert!(!finish_body.contains("finished_at_ms"));
    }

    #[test]
    fn finish_request_only_accepts_finish_states_and_non_negative_results() {
        let valid = CodexResetCreditFinishRequest {
            idempotency_key: "reset-attempt-1".to_string(),
            claim_token: "claim-1".to_string(),
            state: CodexResetCreditAttemptState::Completed,
            upstream_request_id: Some("upstream-1".to_string()),
            result_code: Some("success".to_string()),
            windows_reset: Some(2),
            sanitized_error: None,
        };
        valid.validate().expect("valid finish request");

        let mut invalid_state = valid.clone();
        invalid_state.state = CodexResetCreditAttemptState::Processing;
        assert!(invalid_state.validate().is_err());

        let mut invalid_windows = valid;
        invalid_windows.windows_reset = Some(-1);
        assert!(invalid_windows.validate().is_err());
    }

    #[test]
    fn terminal_states_are_completed_and_failed_only() {
        assert!(CodexResetCreditAttemptState::Completed.is_terminal());
        assert!(CodexResetCreditAttemptState::Failed.is_terminal());
        assert!(!CodexResetCreditAttemptState::Processing.is_terminal());
        assert!(!CodexResetCreditAttemptState::Retryable.is_terminal());
    }

    #[test]
    fn contract_does_not_define_secret_bearing_fields() {
        let source = include_str!("codex_reset_credit.rs");
        for forbidden in [
            ["access", "_token"].concat(),
            ["bearer", "_token"].concat(),
            ["admin", "_token"].concat(),
            ["raw", "_upstream_body"].concat(),
        ] {
            assert!(!source.contains(&forbidden), "forbidden field: {forbidden}");
        }
    }
}
