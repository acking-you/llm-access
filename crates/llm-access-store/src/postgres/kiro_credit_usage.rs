//! Durable account-credit balances for manually allocated Kiro budgets.

use anyhow::Context;
use llm_access_core::store::{AccountModelUsageRollupDelta, AdminKiroStatusCacheUpdate};

use super::{core_store, now_ms, PostgresControlRepository, SqlxTransaction};

pub(super) async fn local_credits(
    tx: &SqlxTransaction<'_>,
    name: &str,
) -> anyhow::Result<(f64, i64, bool)> {
    let row = tx
        .query_opt(
            "SELECT COALESCE(SUM(credit_total), 0)::text,
                COALESCE(SUM(credit_missing_events), 0)::bigint,
                COALESCE(BOOL_AND(credit_history_complete), true)
         FROM llm_account_model_usage_rollups
         WHERE provider_type = 'kiro' AND account_name = $1",
            &[&name],
        )
        .await?
        .context("account credit aggregate missing")?;
    let total: String = row.get(0);
    let total: f64 = total.parse().context("decode account credit aggregate")?;
    anyhow::ensure!(total.is_finite() && total >= 0.0, "invalid account credit aggregate");
    Ok((total, row.get(1), row.get(2)))
}

impl PostgresControlRepository {
    /// Publish the committed counter to the same balance used by inventory,
    /// cached routes, and upstream status refresh. Replay only republishes the
    /// current counter; it never applies the delta a second time.
    pub(super) async fn sync_manual_kiro_credit_balances<'a>(
        &self,
        deltas: impl Iterator<Item = &'a AccountModelUsageRollupDelta>,
    ) -> anyhow::Result<()> {
        let names = deltas
            .filter(|d| d.provider_type == core_store::PROVIDER_KIRO)
            .map(|d| d.account_name.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        if names.is_empty() {
            return Ok(());
        }
        let rows = self
            .client
            .query(
                "SELECT account_name FROM llm_kiro_accounts
             WHERE account_name = ANY($1)
               AND (jsonb_typeof(auth_json -> 'manualUsageLimit') = 'number'
                    OR jsonb_typeof(auth_json -> 'manual_usage_limit') = 'number')",
                &[&names],
            )
            .await
            .context("list affected manual Kiro credit budgets")?;
        for row in rows {
            self.sync_kiro_credit_balance(&row.get::<_, String>(0))
                .await?;
        }
        Ok(())
    }

    pub(super) async fn sync_kiro_credit_balance(&self, name: &str) -> anyhow::Result<()> {
        let tx = self.client.transaction().await?;
        // All manual status writers take this lock before reading the credit
        // counter, preventing a slower upstream refresh from restoring usage.
        let Some(account) = tx
            .query_opt(
                "SELECT COALESCE(auth_json ->> 'manualUsageLimit', auth_json ->> \
                 'manual_usage_limit')
             FROM llm_kiro_accounts WHERE account_name = $1 FOR UPDATE",
                &[&name],
            )
            .await?
        else {
            return Ok(());
        };
        let limit = account
            .get::<_, Option<String>>(0)
            .and_then(|raw| raw.parse::<f64>().ok())
            .and_then(super::normalize_manual_usage_limit);
        let Some(row) = tx
            .query_opt(
                "SELECT balance_json::text, cache_json::text, refreshed_at_ms, expires_at_ms, \
                 last_error
             FROM llm_kiro_status_cache WHERE account_name = $1",
                &[&name],
            )
            .await?
        else {
            return Ok(());
        };
        let balance: Option<core_store::AdminKiroBalanceView> =
            serde_json::from_str(&row.get::<_, String>(0))?;
        let Some(balance) = balance else { return Ok(()) };
        let mut balance = balance.with_manual_usage_limit(limit);
        if limit.is_some() {
            let (total, missing, complete) = local_credits(&tx, name).await?;
            balance = balance.with_local_credit_usage(total, missing, complete);
        }
        let update = AdminKiroStatusCacheUpdate {
            account_name: name.to_string(),
            balance: Some(balance),
            cache: serde_json::from_str(&row.get::<_, String>(1))?,
            refreshed_at_ms: now_ms().max(row.get(2)),
            expires_at_ms: row.get(3),
            last_error: row.get(4),
        };
        tx.execute(
            "UPDATE llm_kiro_status_cache SET balance_json = $2::jsonb,
                    refreshed_at_ms = $3 WHERE account_name = $1",
            &[&name, &serde_json::to_string(&update.balance)?, &update.refreshed_at_ms],
        )
        .await?;
        tx.commit().await?;
        self.publish_current_kiro_status(name).await
    }

    /// Publish the latest committed status while holding the same account lock
    /// used by status writers. A delayed older publisher must not overwrite a
    /// newer balance in the dispatch or shared request cache.
    pub(super) async fn publish_current_kiro_status(&self, name: &str) -> anyhow::Result<()> {
        let tx = self.client.transaction().await?;
        if tx
            .query_opt(
                "SELECT account_name FROM llm_kiro_accounts WHERE account_name = $1 FOR UPDATE",
                &[&name],
            )
            .await?
            .is_none()
        {
            return Ok(());
        }
        let Some(row) = tx
            .query_opt(
                "SELECT balance_json::text, cache_json::text, refreshed_at_ms, expires_at_ms, \
                 last_error FROM llm_kiro_status_cache WHERE account_name = $1",
                &[&name],
            )
            .await?
        else {
            return Ok(());
        };
        let update = AdminKiroStatusCacheUpdate {
            account_name: name.to_string(),
            balance: serde_json::from_str(&row.get::<_, String>(0))?,
            cache: serde_json::from_str(&row.get::<_, String>(1))?,
            refreshed_at_ms: now_ms().max(row.get(2)),
            expires_at_ms: row.get(3),
            last_error: row.get(4),
        };
        self.apply_local_kiro_status(&update);
        self.write_through_kiro_account_status_cache(&update).await;
        tx.commit().await?;
        Ok(())
    }
}
