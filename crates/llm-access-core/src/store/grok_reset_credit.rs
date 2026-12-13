//! Grok's single-use, account-bound weekly allowance reset tokens.


use serde::{Deserialize, Serialize};

/// A reset token granted by Grok's consumer billing service.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GrokResetCredit {
    /// Upstream token identifier, required for redemption.
    pub id: String,
    /// Grant timestamp in Unix milliseconds, when reported.
    pub granted_at_ms: Option<i64>,
    /// Expiry timestamp in Unix milliseconds, when reported.
    pub expires_at_ms: Option<i64>,
}

/// A successfully fetched inventory. `None` on a snapshot means unknown.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct GrokResetCredits {
    /// Tokens returned by the upstream inventory.
    pub credits: Vec<GrokResetCredit>,
}

impl GrokResetCredit {
    /// Automatic and manual redemption require an unexpired, bounded ID.
    pub fn is_available(&self, now_ms: i64) -> bool {
        !self.id.trim().is_empty()
            && self.id.len() <= 256
            && !self.id.chars().any(char::is_control)
            && self.granted_at_ms.is_none_or(|start| start <= now_ms)
            && self.expires_at_ms.is_some_and(|expiry| expiry > now_ms)
    }
}

/// Authoritative allowance immediately before a reset attempt.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GrokResetUsage {
    /// Start of the fresh upstream read, used to reject observations begun
    /// before redemption.
    pub observed_at_ms: i64,
    /// Authoritative percentage of weekly allowance used.
    pub used_percent: f64,
    /// Upstream billing period start.
    pub period_start: String,
    /// Upstream billing period end.
    pub period_end: String,
}

impl GrokResetUsage {
    /// Validate bounds before persistence or upstream submission.
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.used_percent.is_finite() && (0.0..=100.0).contains(&self.used_percent),
            "invalid Grok allowance percentage"
        );
        let (start, end) = self
            .period_bounds()
            .ok_or_else(|| anyhow::anyhow!("invalid Grok allowance period"))?;
        anyhow::ensure!(start < end, "invalid Grok allowance period order");
        Ok(())
    }

    /// Parsed UTC period boundaries, independent of formatting or UTC offset.
    pub fn period_bounds(&self) -> Option<(i64, i64)> {
        if self.period_start.len() > 128 || self.period_end.len() > 128 {
            return None;
        }
        Some((
            chrono::DateTime::parse_from_rfc3339(&self.period_start)
                .ok()?
                .timestamp_millis(),
            chrono::DateTime::parse_from_rfc3339(&self.period_end)
                .ok()?
                .timestamp_millis(),
        ))
    }

    /// A later period or restored allowance within the same period releases a
    /// barrier. Older periods and formatting-only changes cannot release it.
    pub fn restored_since(&self, before: &Self) -> bool {
        let (Some((start, end)), Some((before_start, before_end))) =
            (self.period_bounds(), before.period_bounds())
        else {
            return false;
        };
        (start > before_start && end > before_end)
            || (start == before_start
                && end == before_end
                && self.used_percent < before.used_percent)
    }
}

/// Durable outcome; an uncertain result never authorizes spending another card.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GrokResetOutcome {
    /// Upstream acknowledged successful redemption.
    Completed,
    /// Upstream definitely rejected the operation.
    Failed,
    /// The operation may have succeeded; do not retry it.
    Uncertain,
}

/// Audit and account binding for one specific single-use token.
#[derive(Debug, Clone)]
pub struct GrokResetClaim {
    /// False permits replay but must never create a new upstream attempt.
    pub allow_new: bool,
    /// Local account name for audit.
    pub account_name: String,
    /// Stable upstream identity shared by all local aliases.
    pub user_id: String,
    /// Specific single-use token to redeem.
    pub credit_id: String,
    /// Caller-stable request identifier.
    pub idempotency_key: String,
    /// Sanitized operator fingerprint or automatic actor.
    pub actor: String,
    /// Fresh allowance observation before redemption.
    pub usage: GrokResetUsage,
}

impl GrokResetClaim {
    /// Validate bounds before persistence or upstream submission.
    pub fn validate(&self) -> anyhow::Result<()> {
        for value in [&self.account_name, &self.user_id, &self.credit_id, &self.actor] {
            anyhow::ensure!(
                !value.trim().is_empty()
                    && value.len() <= 256
                    && !value.chars().any(char::is_control),
                "invalid Grok reset account or credit identifier"
            );
        }
        anyhow::ensure!(
            !self.idempotency_key.trim().is_empty()
                && self.idempotency_key.len() <= 128
                && !self.idempotency_key.chars().any(char::is_control),
            "invalid Grok reset idempotency key"
        );
        self.usage.validate()
    }
}

/// Outcome of claiming a single-use reset token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrokResetClaimResult {
    /// Caller owns the durable claim and may submit once.
    Claimed,
    /// Return a previously persisted terminal result without submitting again.
    Replay {
        /// Persisted upstream result.
        outcome: GrokResetOutcome,
        /// Sanitized result summary.
        message: String,
    },
    /// An upstream-account reset is still pending.
    Busy,
    /// The request key is already bound to another operation.
    Conflict,
    /// Replay was allowed but a new operation was not eligible.
    Unavailable,
}

/// Durable token replay and a cross-process, upstream-account reset barrier.

#[llm_access_erased::erased(GrokResetCreditStore)]
pub trait NativeGrokResetCreditStore: Send + Sync {
    /// Atomically reserve a token or replay an existing request.
    fn claim_grok_reset(
        &self,
        claim: &GrokResetClaim,
    ) -> impl std::future::Future<Output = anyhow::Result<GrokResetClaimResult>> + Send;
    /// Record the outcome of the reserved token.
    fn finish_grok_reset(
        &self,
        user_id: &str,
        credit_id: &str,
        outcome: GrokResetOutcome,
        message: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;
    /// Release a pending barrier only after a fresh read proves restored
    /// allowance.
    fn observe_grok_reset_usage(
        &self,
        user_id: &str,
        usage: &GrokResetUsage,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;
}

/// No upstream mutation is permitted without durable storage.
pub struct EmptyGrokResetCreditStore;


impl NativeGrokResetCreditStore for EmptyGrokResetCreditStore {
    /// Atomically reserve a token or replay an existing request.
    async fn claim_grok_reset(&self, _: &GrokResetClaim) -> anyhow::Result<GrokResetClaimResult> {
        anyhow::bail!("Grok reset persistence is not configured")
    }
    /// Record the outcome of the reserved token.
    async fn finish_grok_reset(
        &self,
        _: &str,
        _: &str,
        _: GrokResetOutcome,
        _: &str,
    ) -> anyhow::Result<()> {
        anyhow::bail!("Grok reset persistence is not configured")
    }
    /// Release a pending barrier only after a fresh read proves restored
    /// allowance.
    async fn observe_grok_reset_usage(&self, _: &str, _: &GrokResetUsage) -> anyhow::Result<()> {
        anyhow::bail!("Grok reset persistence is not configured")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reset_barrier_does_not_confuse_old_periods_or_timezone_formatting_with_restoration() {
        let before = GrokResetUsage {
            observed_at_ms: 1,
            used_percent: 100.0,
            period_start: "2026-09-06T00:00:00Z".into(),
            period_end: "2026-09-13T00:00:00Z".into(),
        };
        let mut next = before.clone();
        next.period_start = "2026-09-06T08:00:00+08:00".into();
        assert!(!next.restored_since(&before));
        next.used_percent = 0.0;
        assert!(next.restored_since(&before));
        next.period_start = "2026-08-30T00:00:00Z".into();
        next.period_end = "2026-09-06T00:00:00Z".into();
        assert!(!next.restored_since(&before));
    }
}
