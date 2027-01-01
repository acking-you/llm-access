//! One row per account identity. The nightly claim, directory and individual
//! rejections are independent. An out-of-order write cannot erase a recovery.
use std::time::Duration;

use anyhow::{ensure, Context};
use llm_access_core::store::{
    KiroCatalogLookup, KiroCatalogObservation, KiroCatalogSource, KiroClaudeAbsence,
    KiroClaudeHistories, KiroClaudeHistory, KiroClaudeUpdate, KiroPoolCatalogs,
};
use sqlx_core::{query::query, row::Row};

use super::PostgresControlRepository;

const CACHE_BUDGET: Duration = Duration::from_millis(120);
// Bulk replies can span several WAN windows. No foreground request or
// single-observation write inherits the background inventory deadline.
const WARM_CACHE_BUDGET: Duration = Duration::from_millis(750);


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
            KiroClaudeUpdate::ModelRejected { scope_digest, model, at_ms } => {
                ensure!(at_ms > 0 && !model.is_empty() && model.len() <= 512, "invalid rejection");
                // Only the exact advertised model in this scope can be
                // suppressed. Never change the underlying list or its age.
                let stored = query(
                    "UPDATE llm_kiro_claude_history SET latest = latest ||
                         jsonb_build_object('rejections',
                           COALESCE(latest->'rejections', '{}'::jsonb) ||
                           jsonb_build_object($3::text, $4::bigint),
                         'revision_ms', GREATEST($4, 1 + COALESCE(
                           (latest->>'revision_ms')::bigint, (latest->>'at_ms')::bigint)))
                     WHERE account_name = $1 AND identity_digest = $2
                       AND latest->>'scope_digest' = $5 AND (latest->'listed') ? $3
                       AND COALESCE((latest->'rejections'->>$3)::bigint, 0) < $4
                       AND (latest->>'at_ms')::bigint < $4 + 180000
                     RETURNING latest",
                )
                .bind(name)
                .bind(digest)
                .bind(&model)
                .bind(at_ms)
                .bind(scope_digest)
                .fetch_optional(&self.client.pool).await.context("record Kiro model cooldown")?;
                if let Some(row) = &stored {
                    self.publish_winner(name, digest, row.try_get("latest")?).await?;
                }
                return Ok(stored.is_some());
            },
            KiroClaudeUpdate::Catalog(catalog) => {
                ensure!(
                    catalog.at_ms > 0
                        && catalog.model_count > 0
                        && catalog.claude.len() <= catalog.model_count
                        && catalog.revision_ms.is_none()
                        && catalog.rejections.is_empty(),
                    "invalid catalog observation"
                );
                let absent = catalog.claude.is_empty().then_some(catalog.at_ms);
                let stored = query(
                    "INSERT INTO llm_kiro_claude_history AS seen
                     (account_name, identity_digest, latest, first_at_ms, through_ms, source)
                     VALUES ($1, $2, $3::jsonb, $4, $4, CASE WHEN $4::bigint IS NULL THEN NULL \
                     ELSE 'catalog' END)
                     ON CONFLICT (account_name, identity_digest) DO UPDATE SET
                     latest = CASE WHEN COALESCE((seen.latest->>'at_ms')::bigint, 0) < $5
                       THEN excluded.latest || jsonb_build_object(
                         'revision_ms', GREATEST($5, 1 + COALESCE((seen.latest->>'revision_ms')::bigint, 0)),
                         'rejections', COALESCE((
                           SELECT jsonb_object_agg(key, value::bigint)
                             FROM jsonb_each_text(seen.latest->'rejections')
                            WHERE seen.latest->>'scope_digest' = excluded.latest->>'scope_digest'
                              AND value::bigint > $5 - 180000 AND (excluded.latest->'listed') ? key
                         ), '{}'::jsonb))
                       ELSE seen.latest END,
                     first_at_ms = LEAST(seen.first_at_ms, excluded.first_at_ms),
                     through_ms = CASE WHEN seen.first_at_ms IS NULL OR excluded.first_at_ms < \
                     seen.first_at_ms
                                   THEN excluded.through_ms ELSE seen.through_ms END,
                     source = CASE WHEN seen.first_at_ms IS NULL OR excluded.first_at_ms < \
                     seen.first_at_ms
                                   THEN excluded.source ELSE seen.source END
                     RETURNING latest",
                )
                .bind(name)
                .bind(digest)
                .bind(serde_json::to_value(&catalog)?)
                .bind(absent)
                .bind(catalog.at_ms)
                .fetch_one(&self.client.pool).await.context("persist Kiro model directory")?;
                // Even an out-of-order update writes back the winning row.
                self.publish_winner(name, digest, stored.try_get("latest")?).await?;
                return Ok(true);
            },
        };
        let result = statement
            .execute(&self.client.pool)
            .await
            .context("write Kiro catalog evidence")?;
        Ok(result.rows_affected() == 1)
    }

    async fn publish_winner(
        &self,
        name: &str,
        digest: &str,
        row: serde_json::Value,
    ) -> anyhow::Result<()> {
        if let Some(cache) = &self.request_cache {
            let saved: KiroCatalogObservation = serde_json::from_value(row)?;
            self.publish_catalogs(CACHE_BUDGET, &[(
                cache.kiro_catalog_key(name, digest),
                saved.revision(),
                &saved,
            )])
            .await;
        }
        Ok(())
    }

    async fn publish_catalogs(
        &self,
        budget: Duration,
        entries: &[(String, i64, &KiroCatalogObservation)],
    ) {
        let Some(cache) = &self.request_cache else { return };
        if !matches!(
            tokio::time::timeout(budget, cache.put_kiro_catalogs(entries)).await,
            Ok(Ok(()))
        ) {
            tracing::warn!(
                entries = entries.len(),
                "Kiro directory cache write unavailable; durable observation retained"
            );
        }
    }

    pub(super) async fn load_pool_catalogs(
        &self,
        lookups: &[KiroCatalogLookup],
    ) -> anyhow::Result<KiroPoolCatalogs> {
        self.read_pool_catalogs(lookups, CACHE_BUDGET).await
    }

    pub(super) async fn warm_pool_catalogs(
        &self,
        lookups: &[KiroCatalogLookup],
    ) -> anyhow::Result<KiroPoolCatalogs> {
        self.read_pool_catalogs(lookups, WARM_CACHE_BUDGET).await
    }

    async fn read_pool_catalogs(
        &self,
        lookups: &[KiroCatalogLookup],
        cache_budget: Duration,
    ) -> anyhow::Result<KiroPoolCatalogs> {
        ensure!(lookups.len() <= 200, "Kiro directory batch too large");
        let mut result = KiroPoolCatalogs::new();
        if lookups.is_empty() {
            return Ok(result);
        }
        let mut backfill = None;
        if let Some(cache) = &self.request_cache {
            let keys = lookups
                .iter()
                .map(|q| cache.kiro_catalog_key(&q.name, &q.identity_digest))
                .collect::<Vec<_>>();
            let read = cache.kiro_catalogs::<KiroCatalogObservation>(&keys);
            if let Ok(Ok(rows)) = tokio::time::timeout(cache_budget, read).await {
                backfill = Some(cache);
                for (q, row) in lookups.iter().zip(rows) {
                    if let Some((_, obs)) =
                        row.filter(|(time, obs)| *time == obs.revision() && q.accepts(obs))
                    {
                        result.insert(
                            (q.name.clone(), q.identity_digest.clone()),
                            (obs, KiroCatalogSource::Valkey),
                        );
                    }
                }
            } else {
                // A second cache wait would delay the durable fallback.
                tracing::warn!(entries = lookups.len(), "Kiro directory cache read unavailable");
            }
        }
        // A process can die between COMMIT and publishing to Valkey. Check
        // the heads in one cold-start query. Matching rows only send back
        // their index, and deleted or superseded grants never get replayed.
        let revisions = lookups
            .iter()
            .map(|q| {
                result
                    .get(&(q.name.clone(), q.identity_digest.clone()))
                    .map_or(0, |(row, _)| row.revision())
            })
            .collect::<Vec<_>>();
        let query = query(
            "SELECT q.pos, CASE WHEN q.rev > 0 AND q.rev = GREATEST(
                (h.latest->>'revision_ms')::bigint, (h.latest->>'at_ms')::bigint)
                THEN NULL ELSE h.latest END AS changed
             FROM unnest($1::text[], $2::text[], $3::bigint[]) WITH ORDINALITY
                  AS q(name, digest, rev, pos)
             JOIN llm_kiro_claude_history h
               ON h.account_name = q.name AND h.identity_digest = q.digest
             WHERE h.latest IS NOT NULL",
        )
        .bind(lookups.iter().map(|q| q.name.as_str()).collect::<Vec<_>>())
        .bind(
            lookups
                .iter()
                .map(|q| q.identity_digest.as_str())
                .collect::<Vec<_>>(),
        )
        .bind(revisions)
        .fetch_all(&self.client.pool);
        let rows = match tokio::time::timeout(Duration::from_millis(300), query).await {
            Ok(Ok(rows)) => rows,
            _ if !result.is_empty() => {
                // The shared copy is still a candidate. Do not authorize a
                // send with unchecked model parameters if the head is unknown.
                for (obs, _) in result.values_mut() {
                    obs.runtime_v1 = None;
                }
                tracing::warn!("Kiro directory version unavailable; confirming selected accounts");
                return Ok(result);
            },
            Ok(Err(err)) => return Err(err).context("load Kiro pool catalogs"),
            Err(err) => return Err(err).context("Kiro directory read timed out"),
        };
        let mut verified = KiroPoolCatalogs::new();
        for row in rows {
            let pos: i64 = row.try_get("pos")?;
            let index = usize::try_from(pos)?
                .checked_sub(1)
                .context("invalid directory index")?;
            let q = lookups.get(index).context("invalid directory lookup")?;
            let key = (q.name.clone(), q.identity_digest.clone());
            if let Some(value) = row.try_get::<Option<serde_json::Value>, _>("changed")? {
                if let Ok(obs) = serde_json::from_value::<KiroCatalogObservation>(value) {
                    if q.accepts(&obs) {
                        verified.insert(key, (obs, KiroCatalogSource::Postgres));
                    }
                }
            } else if let Some(cached) = result.remove(&key) {
                verified.insert(key, cached);
            }
        }
        if let Some(cache) = backfill {
            let entries = verified
                .iter()
                .filter(|(_, (_, source))| *source == KiroCatalogSource::Postgres)
                .map(|((name, digest), (obs, _))| {
                    (cache.kiro_catalog_key(name, digest), obs.revision(), obs)
                })
                .collect::<Vec<_>>();
            if !entries.is_empty() {
                self.publish_catalogs(cache_budget, &entries).await;
            }
        }
        Ok(verified)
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
            "SELECT account_name, identity_digest, first_at_ms, through_ms, source,
                    latest - 'runtime_v1' AS latest, denial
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
