//! Durable Grok reset claims, replay, and allowance propagation barriers.

use async_trait::async_trait;
use llm_access_core::store::{
    GrokResetClaim, GrokResetClaimResult, GrokResetCreditStore, GrokResetOutcome, GrokResetUsage,
};

use super::PostgresControlRepository;

#[async_trait]
impl GrokResetCreditStore for PostgresControlRepository {
    async fn claim_grok_reset(
        &self,
        claim: &GrokResetClaim,
    ) -> anyhow::Result<GrokResetClaimResult> {
        claim.validate()?;
        let tx = self.client.transaction().await?;
        tx.execute(
            "INSERT INTO llm_grok_reset_credit_guards (user_id) VALUES ($1) ON CONFLICT DO NOTHING",
            &[&claim.user_id],
        )
        .await?;
        let guard = tx
            .query_opt(
                "SELECT pending_credit_id FROM llm_grok_reset_credit_guards WHERE user_id = $1 \
                 FOR UPDATE",
                &[&claim.user_id],
            )
            .await?
            .ok_or_else(|| anyhow::anyhow!("Grok reset guard missing"))?;
        let key = tx
            .query_opt(
                "SELECT user_id, credit_id, outcome, message FROM llm_grok_reset_credit_attempts \
                 WHERE idempotency_key = $1",
                &[&claim.idempotency_key],
            )
            .await?;
        if let Some(row) = key {
            if row.get::<_, String>(0) != claim.user_id
                || row.get::<_, String>(1) != claim.credit_id
            {
                return Ok(GrokResetClaimResult::Conflict);
            }
            return Ok(match row.get::<_, Option<String>>(2) {
                Some(outcome) => GrokResetClaimResult::Replay {
                    outcome: decode_outcome(&outcome)?,
                    message: row.get(3),
                },
                None => GrokResetClaimResult::Busy,
            });
        }
        if let Some(row) = tx
            .query_opt(
                "SELECT outcome, message FROM llm_grok_reset_credit_attempts WHERE user_id = $1 \
                 AND credit_id = $2 AND outcome IS DISTINCT FROM 'failed'",
                &[&claim.user_id, &claim.credit_id],
            )
            .await?
        {
            return Ok(match row.get::<_, Option<String>>(0) {
                Some(outcome) => GrokResetClaimResult::Replay {
                    outcome: decode_outcome(&outcome)?,
                    message: row.get(1),
                },
                None => GrokResetClaimResult::Busy,
            });
        }
        if guard.get::<_, Option<String>>(0).is_some() {
            return Ok(GrokResetClaimResult::Busy);
        }
        if !claim.allow_new {
            return Ok(GrokResetClaimResult::Unavailable);
        }
        let inserted = tx
            .execute(
                "INSERT INTO llm_grok_reset_credit_attempts (user_id, credit_id, account_name, \
                 idempotency_key, actor) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
                &[
                    &claim.user_id,
                    &claim.credit_id,
                    &claim.account_name,
                    &claim.idempotency_key,
                    &claim.actor,
                ],
            )
            .await?;
        if inserted != 1 {
            return Ok(GrokResetClaimResult::Conflict);
        }
        let usage = serde_json::to_string(&claim.usage)?;
        tx.execute(
            "UPDATE llm_grok_reset_credit_guards SET pending_credit_id = $2, before_usage_json = \
             $3::jsonb WHERE user_id = $1",
            &[&claim.user_id, &claim.credit_id, &usage],
        )
        .await?;
        tx.commit().await?;
        Ok(GrokResetClaimResult::Claimed)
    }

    async fn finish_grok_reset(
        &self,
        user_id: &str,
        credit_id: &str,
        outcome: GrokResetOutcome,
        message: &str,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(message.len() <= 2048, "Grok reset error exceeds size limit");
        let tx = self.client.transaction().await?;
        tx.query_opt(
            "SELECT user_id FROM llm_grok_reset_credit_guards WHERE user_id = $1 FOR UPDATE",
            &[&user_id],
        )
        .await?;
        let updated = tx
            .execute(
                "UPDATE llm_grok_reset_credit_attempts SET outcome = $3, message = $4, \
                 finished_at = clock_timestamp() WHERE user_id = $1 AND credit_id = $2 AND \
                 outcome IS NULL",
                &[&user_id, &credit_id, &encode_outcome(outcome), &message],
            )
            .await?;
        anyhow::ensure!(updated == 1, "Grok reset claim was already finished or missing");
        if outcome == GrokResetOutcome::Failed {
            tx.execute(
                "UPDATE llm_grok_reset_credit_guards SET pending_credit_id = NULL, \
                 before_usage_json = NULL WHERE user_id = $1 AND pending_credit_id = $2",
                &[&user_id, &credit_id],
            )
            .await?;
        }
        tx.commit().await
    }

    async fn observe_grok_reset_usage(
        &self,
        user_id: &str,
        usage: &GrokResetUsage,
    ) -> anyhow::Result<()> {
        usage.validate()?;
        let tx = self.client.transaction().await?;
        let Some(row) = tx
            .query_opt(
                "SELECT pending_credit_id, before_usage_json::text FROM \
                 llm_grok_reset_credit_guards WHERE user_id = $1 FOR UPDATE",
                &[&user_id],
            )
            .await?
        else {
            return Ok(());
        };
        let (Some(credit_id), Some(before)) =
            (row.get::<_, Option<String>>(0), row.get::<_, Option<String>>(1))
        else {
            return Ok(());
        };
        let before: GrokResetUsage = serde_json::from_str(&before)?;
        if !usage.restored_since(&before) {
            return Ok(());
        }
        // A crashed process may never finish its claim. It is never retried;
        // after the transport's maximum lifetime, restored usage can release
        // the barrier without claiming that the abandoned request succeeded.
        let attempt = tx
            .query_opt(
                "SELECT (outcome IS NOT NULL AND $3 > (extract(epoch FROM finished_at) * \
                 1000)::bigint) OR (outcome IS NULL AND started_at < clock_timestamp() - INTERVAL \
                 '5 minutes' AND $3 > (extract(epoch FROM started_at) * 1000)::bigint + 300000) \
                 FROM llm_grok_reset_credit_attempts WHERE user_id = $1 AND credit_id = $2 AND \
                 outcome IS DISTINCT FROM 'failed'",
                &[&user_id, &credit_id, &usage.observed_at_ms],
            )
            .await?;
        if attempt.is_some_and(|row| row.get::<_, bool>(0)) {
            tx.execute(
                "UPDATE llm_grok_reset_credit_attempts SET outcome = 'uncertain', message = \
                 'Reset process ended without a confirmed result', finished_at = \
                 clock_timestamp() WHERE user_id = $1 AND credit_id = $2 AND outcome IS NULL",
                &[&user_id, &credit_id],
            )
            .await?;
            tx.execute(
                "UPDATE llm_grok_reset_credit_guards SET pending_credit_id = NULL, \
                 before_usage_json = NULL WHERE user_id = $1",
                &[&user_id],
            )
            .await?;
        }
        tx.commit().await
    }
}

fn encode_outcome(outcome: GrokResetOutcome) -> &'static str {
    match outcome {
        GrokResetOutcome::Completed => "completed",
        GrokResetOutcome::Failed => "failed",
        GrokResetOutcome::Uncertain => "uncertain",
    }
}

fn decode_outcome(outcome: &str) -> anyhow::Result<GrokResetOutcome> {
    match outcome {
        "completed" => Ok(GrokResetOutcome::Completed),
        "failed" => Ok(GrokResetOutcome::Failed),
        "uncertain" => Ok(GrokResetOutcome::Uncertain),
        _ => anyhow::bail!("Invalid Grok reset outcome"),
    }
}

#[cfg(test)]
mod tests;
