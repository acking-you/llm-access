//! One row per account identity. The nightly claim, directory and individual
//! rejections are independent. An out-of-order write cannot erase a recovery.
use anyhow::{ensure, Context};
use llm_access_core::store::{
    KiroClaudeAbsence, KiroClaudeHistories, KiroClaudeHistory, KiroClaudeUpdate,
};
use sqlx_core::{query::query, row::Row};

use super::PostgresControlRepository;

impl PostgresControlRepository {
    pub(super) async fn update_claude_history(
        &self,
        name: &str,
        digest: &str,
        update: KiroClaudeUpdate,
    ) -> anyhow::Result<bool> {
        self.ensure_connection_alive()?;
        let statement = match update {
            KiroClaudeUpdate::ClaimNight(day) => query(
                "INSERT INTO llm_kiro_claude_history AS seen
                 (account_name, identity_digest, claimed_night_ms)
                 VALUES ($1, $2, $3)
                 ON CONFLICT (account_name, identity_digest) DO UPDATE
                 SET claimed_night_ms = excluded.claimed_night_ms
                 WHERE COALESCE(seen.claimed_night_ms, 0) < excluded.claimed_night_ms",
            )
            .bind(name)
            .bind(digest)
            .bind(day),
            KiroClaudeUpdate::Denial(denial) => {
                ensure!(
                    denial.at_ms > 0 && !denial.model.is_empty() && denial.model.len() <= 512,
                    "invalid model rejection"
                );
                query(
                    "INSERT INTO llm_kiro_claude_history AS seen (account_name, identity_digest, \
                     denial)
                     VALUES ($1, $2, $3::jsonb)
                     ON CONFLICT (account_name, identity_digest) DO UPDATE
                     SET denial = excluded.denial
                     WHERE COALESCE((seen.denial->>'at_ms')::bigint, 0) < $4",
                )
                .bind(name)
                .bind(digest)
                .bind(serde_json::to_value(&denial)?)
                .bind(denial.at_ms)
            },
            KiroClaudeUpdate::Catalog(catalog) => {
                ensure!(
                    catalog.at_ms > 0
                        && catalog.model_count > 0
                        && catalog.claude.len() <= catalog.model_count,
                    "invalid catalog observation"
                );
                let absent = catalog.claude.is_empty().then_some(catalog.at_ms);
                query(
                    "INSERT INTO llm_kiro_claude_history AS seen
                     (account_name, identity_digest, latest, first_at_ms, through_ms, source)
                     VALUES ($1, $2, $3::jsonb, $4, $4, CASE WHEN $4::bigint IS NULL THEN NULL \
                     ELSE 'catalog' END)
                     ON CONFLICT (account_name, identity_digest) DO UPDATE SET
                     latest = CASE WHEN COALESCE((seen.latest->>'at_ms')::bigint, 0) < $5
                                   THEN excluded.latest ELSE seen.latest END,
                     first_at_ms = LEAST(seen.first_at_ms, excluded.first_at_ms),
                     through_ms = CASE WHEN seen.first_at_ms IS NULL OR excluded.first_at_ms < \
                     seen.first_at_ms
                                   THEN excluded.through_ms ELSE seen.through_ms END,
                     source = CASE WHEN seen.first_at_ms IS NULL OR excluded.first_at_ms < \
                     seen.first_at_ms
                                   THEN excluded.source ELSE seen.source END",
                )
                .bind(name)
                .bind(digest)
                .bind(serde_json::to_value(&catalog)?)
                .bind(absent)
                .bind(catalog.at_ms)
            },
        };
        let result = statement
            .execute(&self.client.pool)
            .await
            .context("write Kiro catalog evidence")?;
        Ok(result.rows_affected() == 1)
    }

    pub(super) async fn load_claude_history(
        &self,
        names: &[String],
    ) -> anyhow::Result<KiroClaudeHistories> {
        if names.is_empty() {
            return Ok(Default::default());
        }
        self.ensure_connection_alive()?;
        let rows = query(
            "SELECT account_name, identity_digest, first_at_ms, through_ms, source, latest, denial
             FROM llm_kiro_claude_history WHERE account_name = ANY($1::text[])",
        )
        .bind(names)
        .fetch_all(&self.client.pool)
        .await
        .context("load Kiro catalog observations")?;
        let mut result = KiroClaudeHistories::new();
        for row in rows {
            let first = match row.try_get::<Option<i64>, _>("first_at_ms")? {
                Some(first_at_ms) => Some(KiroClaudeAbsence {
                    first_at_ms,
                    through_ms: row.try_get("through_ms")?,
                    source: row.try_get("source")?,
                }),
                None => None,
            };
            let latest = row
                .try_get::<Option<serde_json::Value>, _>("latest")?
                .map(serde_json::from_value)
                .transpose()?;
            let denial = row
                .try_get::<Option<serde_json::Value>, _>("denial")?
                .map(serde_json::from_value)
                .transpose()?;
            result.insert(
                (row.try_get("account_name")?, row.try_get("identity_digest")?),
                KiroClaudeHistory {
                    first,
                    latest,
                    denial,
                },
            );
        }
        Ok(result)
    }
}
