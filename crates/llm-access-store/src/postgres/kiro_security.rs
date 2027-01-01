//! One statement keeps counts and the page consistent. Only event labels
//! cross this read path, never the catalog or the account credential row.

use anyhow::{ensure, Context};
use llm_access_core::store::{KiroSecurityBrief, KiroSecurityFilter};
use sqlx_core::query_scalar::query_scalar;

use super::PostgresControlRepository;

const DAY: i64 = 86_400_000;

impl PostgresControlRepository {
    pub(super) async fn read_kiro_security_brief(
        &self,
        filter: KiroSecurityFilter,
    ) -> anyhow::Result<KiroSecurityBrief> {
        let start = filter.day_start_ms;
        ensure!((6 * DAY..=i64::MAX - DAY).contains(&start), "invalid brief date");
        let kind = serde_json::to_value(filter.kind)?;
        let limit = filter.page.limit.clamp(1, 100) as i64;
        let offset = i64::try_from(filter.page.offset).context("invalid event offset")?;
        let result = query_scalar::<_, serde_json::Value>(
            "WITH week AS MATERIALIZED (
                SELECT id, account_name, kind, previous_state, state, previous_at_ms,
                       observed_at_ms, source,
                       $1::bigint - (($2::bigint - 1 - observed_at_ms) / 86400000) * 86400000 AS \
             day_start_ms
                FROM llm_kiro_security_events
                WHERE NOT baseline AND observed_at_ms >= $3 AND observed_at_ms < $2
                  AND id <= $4
             ), counts AS (
                SELECT day_start_ms, kind, count(DISTINCT account_name) AS accounts, count(*) AS \
             changes
                FROM week GROUP BY GROUPING SETS ((day_start_ms, kind), (day_start_ms))
             ), selected AS (
                SELECT id, account_name, kind, previous_state, state, previous_at_ms, \
             observed_at_ms, source
                FROM week WHERE day_start_ms = $1 AND ($5::text IS NULL OR kind = $5)
             ), page AS (
                SELECT * FROM selected ORDER BY observed_at_ms DESC, id DESC LIMIT $6 OFFSET $7
             )
             SELECT jsonb_build_object(
                'tracking_since_ms', (SELECT applied_at_ms FROM llm_access_schema_migrations WHERE \
             version = 133),
                'day_start_ms', $1::bigint, 'through_id', COALESCE((SELECT max(id) FROM week), 0),
                'counts', COALESCE((SELECT jsonb_agg(counts ORDER BY day_start_ms, kind) FROM \
             counts), '[]'::jsonb),
                'total', (SELECT count(*) FROM selected), 'offset', $7::bigint, 'limit', \
             $6::bigint,
                'events', COALESCE((SELECT jsonb_agg(page ORDER BY observed_at_ms DESC, id DESC) \
             FROM page), '[]'::jsonb)
             )",
        )
        .bind(start)
        .bind(start + DAY)
        .bind(start - 6 * DAY)
        .bind(filter.through_id.unwrap_or(i64::MAX))
        .bind(kind.as_str())
        .bind(limit)
        .bind(offset)
        .fetch_one(&self.client.pool)
        .await
        .context("read Kiro daily security changes")?;
        serde_json::from_value(result).context("decode Kiro security brief")
    }
}
