//! API-key bundle reads/pagination/summaries + the `AdminKeyStore` impl.

use std::collections::BTreeMap;

use anyhow::Context;
use llm_access_core::store::{
    self as core_store, native::AdminKeyStore, AdminKey, AdminKeyPageQuery, AdminKeyPatch,
    AdminKeySortMode, AdminKeysPage, AdminPageRequest, AuthenticatedKey, NewAdminKey,
};

use super::{
    decode::{
        admin_key_from_bundle, decode_fallback, decode_key_bundle_row, decode_kiro_admin_key_row,
    },
    PostgresControlRepository,
};
use crate::records::{KeyBundle, KeyRecord, KeyRouteConfig};

const KEY_COLUMNS: &str = include_str!("key_projection.sql");
impl PostgresControlRepository {
    pub(super) async fn load_authenticated_key_by_hash(
        &self,
        key_hash: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        self.ensure_connection_alive()?;
        let row = self
            .client
            .query_opt(
                "SELECT
                    k.key_id, k.name, k.provider_type, k.protocol_family, k.status,
                    r.kiro_review_policy::text AS kiro_review_policy,
                    k.quota_billable_limit, COALESCE(u.billable_tokens, 0) AS billable_tokens_used,
                    COALESCE(r.codex_full_request_logging_enabled, FALSE) AS full_request_logging_enabled,
                    COALESCE(r.kiro_thinking_guard_enabled, FALSE) AS kiro_thinking_guard_enabled,
                    COALESCE(r.moderation_fallback_enabled, FALSE) AS moderation_fallback_enabled,
                    (COALESCE(r.codex_fallback, '{}'::jsonb)
                        || jsonb_strip_nulls(jsonb_build_object(
                            'review_kiro_key_id', r.review_kiro_key_id,
                            'review_opencode_key_id', r.review_opencode_key_id,
                            'sol_pool_fallback', COALESCE(r.kiro_sol_pool_fallback, FALSE)
                        )))::text AS fallback,
                    r.request_max_concurrency, r.request_min_start_interval_ms,
                    COALESCE(r.cursor_cache_hit_rate_bps, 8000) AS cursor_cache_hit_rate_bps,
                    COALESCE(r.reasoning_effort, 'medium') AS reasoning_effort,
                    COALESCE(r.reasoning_mode, 'default') AS reasoning_mode,
                    COALESCE(r.kiro_context_compaction_enabled, FALSE) AS kiro_context_compaction_enabled,
                    COALESCE(r.kiro_low_load_routing_enabled, TRUE) AS kiro_low_load_routing_enabled,
                    COALESCE(r.kiro_claude_auto_approve_enabled, FALSE) AS kiro_claude_auto_approve_enabled,
                    COALESCE(r.kiro_image_pruning_enabled, FALSE) AS kiro_image_pruning_enabled
                 FROM llm_keys k
                 LEFT JOIN llm_key_route_config r ON r.key_id = k.key_id
                 LEFT JOIN llm_key_usage_rollups u ON u.key_id = k.key_id
                 WHERE k.key_hash = $1 AND k.provider_type IN ('kiro', 'cursor', 'opencode')",
                &[&key_hash],
            )
            .await
            .context("load authenticated key by hash")?;
        row.map(|row| {
            Ok(AuthenticatedKey {
                cursor_cache_hit_rate_bps: u16::try_from(row.get::<_, i32>("cursor_cache_hit_rate_bps"))?,
                reasoning_mode: core_store::KeyReasoningMode::parse(row.get::<_, &str>("reasoning_mode"))
                    .context("decode Kiro reasoning mode")?,
                reasoning_effort: llm_access_core::store::KeyReasoningEffort::parse(
                    row.get::<_, &str>("reasoning_effort"),
                )
                .context("decode key reasoning effort")?,
                request_max_concurrency: row
                    .get::<_, Option<i64>>("request_max_concurrency")
                    .and_then(|v| u64::try_from(v).ok()),
                request_min_start_interval_ms: row
                    .get::<_, Option<i64>>("request_min_start_interval_ms")
                    .and_then(|v| u64::try_from(v).ok()),
                key_id: row.get("key_id"),
                key_name: row.get("name"),
                provider_type: row.get("provider_type"),
                protocol_family: row.get("protocol_family"),
                status: row.get("status"),
                quota_billable_limit: row.get("quota_billable_limit"),
                billable_tokens_used: row.get::<_, i64>("billable_tokens_used"),
                full_request_logging_enabled: row.get("full_request_logging_enabled"),
                kiro_thinking_guard_enabled: row.get("kiro_thinking_guard_enabled"),
                kiro_context_compaction_enabled: row.get("kiro_context_compaction_enabled"),
                kiro_claude_auto_approve_enabled: row.get("kiro_claude_auto_approve_enabled"),
                kiro_image_pruning_enabled: row.get("kiro_image_pruning_enabled"),
                kiro_low_load_routing_enabled: row.get("kiro_low_load_routing_enabled"),
                moderation_fallback_enabled: row.get("moderation_fallback_enabled"),
                fallback: decode_fallback(row.get("fallback"), row.get("kiro_review_policy"))?,
            })
        })
        .transpose()
    }

    pub(super) async fn load_key_hashes_by_ids(
        &self,
        key_ids: &[String],
    ) -> anyhow::Result<BTreeMap<String, String>> {
        if key_ids.is_empty() {
            return Ok(BTreeMap::new());
        }
        self.ensure_connection_alive()?;
        let rows = self
            .client
            .query(
                "SELECT key_id, key_hash
                 FROM llm_keys
                 WHERE key_id = ANY($1)",
                &[&key_ids],
            )
            .await
            .context("load key hashes by ids")?;
        Ok(rows
            .into_iter()
            .map(|row| (row.get::<_, String>(0), row.get::<_, String>(1)))
            .collect())
    }

    pub(super) async fn load_key_bundle_by_id(
        &self,
        key_id: &str,
    ) -> anyhow::Result<Option<KeyBundle>> {
        self.ensure_connection_alive()?;
        let row = self
            .client
            .query_opt(
                concat!("SELECT ", include_str!("key_projection.sql"), "
                 FROM llm_keys k
                 LEFT JOIN llm_key_route_config r ON r.key_id = k.key_id
                 LEFT JOIN llm_key_usage_rollups u ON u.key_id = k.key_id
                 WHERE k.key_id = $1"),
                &[&key_id],
            )
            .await
            .context("load key bundle by id")?;
        row.map(decode_key_bundle_row).transpose()
    }

    pub(super) async fn list_key_bundles(&self) -> anyhow::Result<Vec<KeyBundle>> {
        self.ensure_connection_alive()?;
        let rows = self
            .client
            .query(
                concat!("SELECT ", include_str!("key_projection.sql"), "
                 FROM llm_keys k
                 LEFT JOIN llm_key_route_config r ON r.key_id = k.key_id
                 LEFT JOIN llm_key_usage_rollups u ON u.key_id = k.key_id
                 WHERE k.provider_type IN ('kiro', 'cursor', 'opencode')
                 ORDER BY k.created_at_ms DESC, k.key_id DESC"),
                &[],
            )
            .await
            .context("list key bundles")?;
        rows.into_iter()
            .map(decode_key_bundle_row)
            .collect::<anyhow::Result<Vec<_>>>()
    }

    async fn admin_keys_summary(
        &self,
        provider_type: Option<&str>,
    ) -> anyhow::Result<core_store::AdminKeysSummary> {
        self.ensure_connection_alive()?;
        let provider = provider_type.map(str::to_string);
        let row = self
            .client
            .query_one(
                "SELECT
                    COUNT(*)::BIGINT,
                    COALESCE(SUM(CASE WHEN k.public_visible THEN 1 ELSE 0 END), 0)::BIGINT,
                    COALESCE(SUM(CASE WHEN k.status = 'active' THEN 1 ELSE 0 END), 0)::BIGINT,
                    COALESCE(SUM(CASE WHEN k.status = 'disabled' THEN 1 ELSE 0 END), 0)::BIGINT,
                    COALESCE(SUM(k.quota_billable_limit), 0)::BIGINT,
                    COALESCE(SUM(k.quota_billable_limit - COALESCE(u.billable_tokens, 0)), \
                 0)::BIGINT,
                    COALESCE(SUM(u.input_uncached_tokens), 0)::BIGINT,
                    COALESCE(SUM(u.input_cached_tokens), 0)::BIGINT,
                    COALESCE(SUM(u.output_tokens), 0)::BIGINT,
                    COALESCE(SUM(u.billable_tokens), 0)::BIGINT,
                    COALESCE(SUM((u.credit_total)::DOUBLE PRECISION), 0)::DOUBLE PRECISION,
                    COALESCE(SUM(u.credit_missing_events), 0)::BIGINT
                 FROM llm_keys k
                 LEFT JOIN llm_key_usage_rollups u ON u.key_id = k.key_id
                 WHERE k.provider_type IN ('kiro', 'cursor', 'opencode') AND ($1::text IS NULL OR k.provider_type = $1)",
                &[&provider],
            )
            .await
            .context("summarize postgres key bundles")?;
        Ok(core_store::AdminKeysSummary {
            total: row.get::<_, i64>(0).max(0) as usize,
            public_visible_count: row.get::<_, i64>(1).max(0) as usize,
            active_count: row.get::<_, i64>(2).max(0) as usize,
            disabled_count: row.get::<_, i64>(3).max(0) as usize,
            quota_billable_limit_sum: row.get::<_, i64>(4).max(0) as u64,
            remaining_billable_sum: row.get(5),
            usage_input_uncached_tokens_sum: row.get::<_, i64>(6).max(0) as u64,
            usage_input_cached_tokens_sum: row.get::<_, i64>(7).max(0) as u64,
            usage_output_tokens_sum: row.get::<_, i64>(8).max(0) as u64,
            usage_billable_tokens_sum: row.get::<_, i64>(9).max(0) as u64,
            usage_credit_total: row.get(10),
            usage_credit_missing_events: row.get::<_, i64>(11).max(0) as u64,
        })
    }

    async fn list_key_bundles_page(
        &self,
        provider_type: Option<&str>,
        page: AdminPageRequest,
    ) -> anyhow::Result<AdminKeysPage> {
        if provider_type == Some(core_store::PROVIDER_KIRO) {
            return self
                .list_kiro_key_bundles_page_with_candidate_summaries(page)
                .await;
        }
        self.ensure_connection_alive()?;
        let provider = provider_type.map(str::to_string);
        let total = self
            .client
            .query_one(
                "SELECT COUNT(*)
                 FROM llm_keys k
                 WHERE k.provider_type IN ('kiro', 'cursor', 'opencode') AND ($1::text IS NULL OR k.provider_type = $1)",
                &[&provider],
            )
            .await
            .context("count postgres key bundles page")?
            .get::<_, i64>(0)
            .max(0) as usize;
        let limit = page.limit.max(1);
        let offset = page.offset;
        let rows = self
            .client
            .query(
                concat!("SELECT ", include_str!("key_projection.sql"), "
                 FROM llm_keys k
                 LEFT JOIN llm_key_route_config r ON r.key_id = k.key_id
                 LEFT JOIN llm_key_usage_rollups u ON u.key_id = k.key_id
                 WHERE k.provider_type IN ('kiro', 'cursor', 'opencode') AND ($1::text IS NULL OR k.provider_type = $1)
                 ORDER BY k.created_at_ms DESC, k.key_id DESC
                 LIMIT $2 OFFSET $3"),
                &[&provider, &(limit as i64), &(offset as i64)],
            )
            .await
            .context("list postgres key bundles page")?;
        let keys = rows
            .into_iter()
            .map(decode_key_bundle_row)
            .map(|bundle| bundle.map(|bundle| admin_key_from_bundle(&bundle)))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let summary = self.admin_keys_summary(provider_type).await?;
        Ok(AdminKeysPage {
            has_more: page.has_more(keys.len(), total),
            keys,
            summary,
            total,
            limit,
            offset,
        })
    }

    async fn list_kiro_key_bundles_page_with_candidate_summaries(
        &self,
        page: AdminPageRequest,
    ) -> anyhow::Result<AdminKeysPage> {
        self.ensure_connection_alive()?;
        let summary = self
            .admin_keys_summary(Some(core_store::PROVIDER_KIRO))
            .await?;
        let total = summary.total;
        let limit = page.limit.max(1);
        let offset = page.offset;
        let provider = core_store::PROVIDER_KIRO.to_string();
        let rows = self
            .client
            .query(
                concat!("WITH page_keys AS (
                    SELECT ", include_str!("key_projection.sql"), ",
                        r.auto_account_names_json AS group_candidates,
                        g.account_names_json AS group_account_names_json,
                        COALESCE(NULLIF(r.route_strategy, ''), 'auto') AS route_strategy_norm
                    FROM llm_keys k
                    LEFT JOIN llm_key_route_config r ON r.key_id = k.key_id
                    LEFT JOIN llm_key_usage_rollups u ON u.key_id = k.key_id
                    LEFT JOIN llm_account_groups g
                        ON g.group_id = r.account_group_id
                       AND g.provider_type = $1
                    WHERE k.provider_type = $1
                    ORDER BY k.created_at_ms DESC, k.key_id DESC
                    LIMIT $2 OFFSET $3
                 ),
                 all_accounts AS (
                    SELECT account_name
                    FROM llm_kiro_accounts
                 ),
                 group_candidates AS (
                    SELECT
                        page_keys.key_id,
                        candidate.account_name AS account_name
                    FROM page_keys
                    CROSS JOIN LATERAL jsonb_array_elements_text(
                        COALESCE(page_keys.group_account_names_json, '[]'::jsonb)
                    ) AS candidate(account_name)
                    WHERE page_keys.route_strategy_norm IN ('auto', 'fixed')
                      AND page_keys.group_account_names_json IS NOT NULL
                 ),
                 fixed_candidates AS (
                    SELECT
                        page_keys.key_id,
                        page_keys.fixed_account_name AS account_name
                    FROM page_keys
                    WHERE page_keys.route_strategy_norm = 'fixed'
                      AND page_keys.group_account_names_json IS NULL
                 ),
                 auto_named_candidates AS (
                    SELECT
                        page_keys.key_id,
                        candidate.account_name AS account_name
                    FROM page_keys
                    CROSS JOIN LATERAL jsonb_array_elements_text(
                        COALESCE(page_keys.group_candidates, '[]'::jsonb)
                    ) AS candidate(account_name)
                    WHERE page_keys.route_strategy_norm = 'auto'
                      AND page_keys.group_account_names_json IS NULL
                      AND COALESCE(
                            jsonb_typeof(page_keys.group_candidates) = 'array'
                            AND jsonb_array_length(page_keys.group_candidates) > 0,
                            FALSE
                        )
                 ),
                 all_auto_candidates AS (
                    SELECT
                        page_keys.key_id,
                        all_accounts.account_name
                    FROM page_keys
                    CROSS JOIN all_accounts
                    WHERE page_keys.route_strategy_norm = 'auto'
                      AND page_keys.group_account_names_json IS NULL
                      AND NOT COALESCE(
                            jsonb_typeof(page_keys.group_candidates) = 'array'
                            AND jsonb_array_length(page_keys.group_candidates) > 0,
                            FALSE
                        )
                 ),
                 key_candidate_names AS (
                    SELECT key_id, account_name FROM group_candidates
                    UNION ALL
                    SELECT key_id, account_name FROM fixed_candidates
                    UNION ALL
                    SELECT key_id, account_name FROM auto_named_candidates
                    UNION ALL
                    SELECT key_id, account_name FROM all_auto_candidates
                 ),
                 valid_key_candidates AS (
	                    SELECT DISTINCT
	                        candidates.key_id,
	                        accounts.account_name,
	                        accounts.status = 'active'
	                            AND NOT CASE
	                                WHEN jsonb_typeof(accounts.auth_json -> 'disabled') = 'boolean'
	                                THEN (accounts.auth_json ->> 'disabled')::boolean
	                                ELSE false
	                            END AS enabled,
	                        CASE COALESCE(
	                            NULLIF(
	                                BTRIM(
	                                    COALESCE(
	                                        accounts.auth_json ->> 'poolStrategy',
	                                        accounts.auth_json ->> 'pool_strategy'
	                                    )
	                                ),
	                                ''
	                            ),
	                            'balanced'
	                        )
	                            WHEN 'credit_first' THEN 'credit_first'
	                            ELSE 'balanced'
	                        END AS pool_strategy
	                    FROM key_candidate_names candidates
	                    JOIN llm_kiro_accounts accounts
	                      ON accounts.account_name = candidates.account_name
	                    WHERE candidates.account_name IS NOT NULL
	                 ),
	                 key_candidate_summary AS (
	                    SELECT
	                        candidates.key_id,
	                        COUNT(*)::BIGINT AS candidate_count,
	                        COUNT(*) FILTER (WHERE candidates.enabled)::BIGINT
	                            AS enabled_candidate_count,
	                        COUNT(*) FILTER (WHERE NOT candidates.enabled)::BIGINT
	                            AS disabled_candidate_count,
	                        COUNT(*) FILTER (
	                            WHERE candidates.pool_strategy = page_keys.preferred_pool_strategy
	                        )::BIGINT AS preferred_pool_candidate_count,
	                        COUNT(*) FILTER (
	                            WHERE status.balance_json IS NOT NULL
	                              AND status.balance_json <> 'null'::jsonb
                        )::BIGINT AS loaded_balance_count,
                        COUNT(*) FILTER (
                            WHERE status.balance_json IS NULL
                              OR status.balance_json = 'null'::jsonb
                        )::BIGINT AS missing_balance_count,
                        COALESCE(SUM(
                            CASE
                                WHEN status.balance_json IS NOT NULL
                                 AND status.balance_json <> 'null'::jsonb
                                THEN GREATEST(
                                    COALESCE(
                                        (status.balance_json ->> 'usage_limit')::double precision,
                                        0.0
                                    ),
                                    0.0
                                )
                                ELSE 0.0
                            END
                        ), 0.0) AS total_limit,
                        COALESCE(SUM(
                            CASE
                                WHEN status.balance_json IS NOT NULL
                                 AND status.balance_json <> 'null'::jsonb
                                THEN GREATEST(
                                    COALESCE(
                                        (status.balance_json ->> 'remaining')::double precision,
                                        0.0
                                    ),
                                    0.0
                                )
                                ELSE 0.0
                            END
                        ), 0.0) AS total_remaining
	                    FROM valid_key_candidates candidates
                        JOIN page_keys ON page_keys.key_id = candidates.key_id
	                    LEFT JOIN llm_kiro_status_cache status
	                      ON status.account_name = candidates.account_name
	                    GROUP BY candidates.key_id, page_keys.preferred_pool_strategy
                 )
                 SELECT
                    page_keys.*,
                    COALESCE(summary.candidate_count, 0) AS candidate_count,
                    COALESCE(summary.enabled_candidate_count, 0) AS enabled_candidate_count,
                    COALESCE(summary.disabled_candidate_count, 0) AS disabled_candidate_count,
                    COALESCE(summary.preferred_pool_candidate_count, 0) AS preferred_pool_candidate_count,
                    COALESCE(summary.loaded_balance_count, 0) AS loaded_balance_count,
                    COALESCE(summary.missing_balance_count, 0) AS missing_balance_count,
                    COALESCE(summary.total_limit, 0.0) AS total_limit,
                    COALESCE(summary.total_remaining, 0.0) AS total_remaining
                 FROM page_keys
                 LEFT JOIN key_candidate_summary summary
                   ON summary.key_id = page_keys.key_id
                 ORDER BY page_keys.created_at_ms DESC, page_keys.key_id DESC"),
                &[&provider, &(limit as i64), &(offset as i64)],
            )
            .await
            .context("list postgres kiro key bundles page with candidate summaries")?;
        let keys = rows
            .into_iter()
            .map(decode_kiro_admin_key_row)
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(AdminKeysPage {
            has_more: page.has_more(keys.len(), total),
            keys,
            summary,
            total,
            limit,
            offset,
        })
    }

    async fn find_key_referencing_account_group(
        &self,
        provider_type: &str,
        group_id: &str,
    ) -> anyhow::Result<Option<AdminKey>> {
        self.ensure_connection_alive()?;
        let row = self
            .client
            .query_opt(
                concat!("SELECT ", include_str!("key_projection.sql"), "
                 FROM llm_keys k
                 JOIN llm_key_route_config r ON r.key_id = k.key_id
                 LEFT JOIN llm_key_usage_rollups u ON u.key_id = k.key_id
                 WHERE k.provider_type = $1
                   AND (
                        r.account_group_id = $2
                        OR EXISTS (
                            SELECT 1
                            FROM jsonb_each_text(
                                COALESCE(
                                    r.kiro_model_group_preferences_json,
                                    '{}'::jsonb
                                )
                            ) AS model_group(model_name, referenced_group_id)
                            WHERE model_group.referenced_group_id = $2
                        )
                   )
                 ORDER BY k.created_at_ms DESC, k.key_id DESC
                 LIMIT 1"),
                &[&provider_type, &group_id],
            )
            .await
            .context("find postgres key referencing account group")?;
        row.map(decode_key_bundle_row)
            .transpose()
            .map(|bundle| bundle.map(|bundle| admin_key_from_bundle(&bundle)))
    }

    pub(super) async fn save_key_settings(
        &self,
        key: &KeyRecord,
        route: &KeyRouteConfig,
    ) -> anyhow::Result<()> {
        let mut tx = self.client.pool.begin().await.context("begin key update")?;
        Self::write_key(&mut tx, key, route, false).await?;
        tx.commit().await.context("commit key settings")?;
        Ok(())
    }

    async fn write_key(
        tx: &mut sqlx_postgres::PgTransaction<'_>,
        key: &KeyRecord,
        route: &KeyRouteConfig,
        create_only: bool,
    ) -> anyhow::Result<()> {
        // Older independent provider binaries read all keys and reject unknown
        // fields in codex_fallback. Store this new selector in its own column.
        let mut stored_fallback = route.fallback.clone();
        let sol_pool_fallback = std::mem::take(&mut stored_fallback.sol_pool_fallback);
        let review_kiro_key_id = stored_fallback.review_kiro_key_id.take();
        let review_opencode_key_id = stored_fallback.review_opencode_key_id.take();
        let review_policy = super::review_policy::take(&mut stored_fallback)?;
        let stored_fallback_json = serde_json::to_string(&stored_fallback)?;
        let saved = sqlx_core::query::query(
            "INSERT INTO llm_keys (
                    key_id, name, secret, key_hash, status, provider_type, protocol_family,
                    public_visible, quota_billable_limit, created_at_ms, updated_at_ms
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
                 ON CONFLICT(key_id) DO UPDATE SET
                    name = EXCLUDED.name,
                    secret = EXCLUDED.secret,
                    key_hash = EXCLUDED.key_hash,
                    status = EXCLUDED.status,
                    provider_type = EXCLUDED.provider_type,
                    protocol_family = EXCLUDED.protocol_family,
                    public_visible = EXCLUDED.public_visible,
                    quota_billable_limit = EXCLUDED.quota_billable_limit,
                    created_at_ms = EXCLUDED.created_at_ms,
                    updated_at_ms = EXCLUDED.updated_at_ms
             WHERE NOT $12",
        )
        .bind(&key.key_id)
        .bind(&key.name)
        .bind(&key.secret)
        .bind(&key.key_hash)
        .bind(&key.status)
        .bind(&key.provider_type)
        .bind(&key.protocol_family)
        .bind(key.public_visible)
        .bind(key.quota_billable_limit)
        .bind(key.created_at_ms)
        .bind(key.updated_at_ms)
        .bind(create_only)
        .execute(&mut **tx)
        .await
        .context("upsert key")?;
        anyhow::ensure!(saved.rows_affected() == 1, "key id already exists");
        sqlx_core::query::query(
            "INSERT INTO llm_key_route_config (
                key_id, route_strategy, fixed_account_name, auto_account_names_json, \
             account_group_id,
                preferred_pool_strategy, model_name_map_json, request_max_concurrency,
                request_min_start_interval_ms, moderation_enabled, moderation_fallback_enabled,
                kiro_request_validation_enabled, kiro_cache_estimation_enabled,
                kiro_zero_cache_debug_enabled, kiro_full_request_logging_enabled,
                kiro_remote_media_resolution_enabled, kiro_latency_routing_enabled,
                kiro_thinking_guard_enabled, kiro_cache_policy_override_json,
                kiro_billable_model_multipliers_override_json, kiro_anthropic_upstream_pool_mode,
                kiro_model_group_preferences_json, kiro_model_channel_preferences_json,
                codex_full_request_logging_enabled, kiro_policy_fallback_enabled,
                kiro_policy_fallback_model, codex_fallback, cursor_cache_hit_rate_bps, \
             reasoning_effort,
                reasoning_mode, kiro_context_compaction_enabled, kiro_low_load_routing_enabled,
                kiro_claude_auto_approve_enabled, review_kiro_key_id, review_opencode_key_id,
                kiro_image_pruning_enabled, kiro_review_policy, kiro_sol_pool_fallback
             ) VALUES (
                $1, $2, $3, $4::jsonb, $5, $6, $7::jsonb, $8, $9, $10, $11, $12, $13, $14, $15, \
             $16, $17,
                $18, $19::jsonb, $20::jsonb, $21, COALESCE($22::jsonb, '{}'::jsonb),
                COALESCE($23::jsonb, '{}'::jsonb), $24, $25, $26, $27::jsonb, $28, $29, $30, $31, \
             $32,
                $33, $34, $35, $36, $37::jsonb, $38
             )
             ON CONFLICT(key_id) DO UPDATE SET
                route_strategy = EXCLUDED.route_strategy,
                fixed_account_name = EXCLUDED.fixed_account_name,
                auto_account_names_json = EXCLUDED.auto_account_names_json,
                account_group_id = EXCLUDED.account_group_id,
                preferred_pool_strategy = EXCLUDED.preferred_pool_strategy,
                model_name_map_json = EXCLUDED.model_name_map_json,
                request_max_concurrency = EXCLUDED.request_max_concurrency,
                request_min_start_interval_ms = EXCLUDED.request_min_start_interval_ms,
                moderation_enabled = EXCLUDED.moderation_enabled,
                moderation_fallback_enabled = EXCLUDED.moderation_fallback_enabled,
                kiro_request_validation_enabled = EXCLUDED.kiro_request_validation_enabled,
                kiro_cache_estimation_enabled = EXCLUDED.kiro_cache_estimation_enabled,
                kiro_zero_cache_debug_enabled = EXCLUDED.kiro_zero_cache_debug_enabled,
                kiro_full_request_logging_enabled = EXCLUDED.kiro_full_request_logging_enabled,
                kiro_remote_media_resolution_enabled = \
             EXCLUDED.kiro_remote_media_resolution_enabled,
                kiro_latency_routing_enabled = EXCLUDED.kiro_latency_routing_enabled,
                kiro_thinking_guard_enabled = EXCLUDED.kiro_thinking_guard_enabled,
                kiro_cache_policy_override_json = EXCLUDED.kiro_cache_policy_override_json,
                kiro_billable_model_multipliers_override_json = \
             EXCLUDED.kiro_billable_model_multipliers_override_json,
                kiro_anthropic_upstream_pool_mode = EXCLUDED.kiro_anthropic_upstream_pool_mode,
                kiro_model_group_preferences_json = EXCLUDED.kiro_model_group_preferences_json,
                kiro_model_channel_preferences_json = EXCLUDED.kiro_model_channel_preferences_json,
                codex_full_request_logging_enabled = EXCLUDED.codex_full_request_logging_enabled,
                kiro_policy_fallback_enabled = EXCLUDED.kiro_policy_fallback_enabled,
                kiro_policy_fallback_model = EXCLUDED.kiro_policy_fallback_model,
                codex_fallback = EXCLUDED.codex_fallback,
                cursor_cache_hit_rate_bps = EXCLUDED.cursor_cache_hit_rate_bps,
                reasoning_effort = EXCLUDED.reasoning_effort,
                reasoning_mode = EXCLUDED.reasoning_mode,
                kiro_context_compaction_enabled = EXCLUDED.kiro_context_compaction_enabled,
                kiro_low_load_routing_enabled = EXCLUDED.kiro_low_load_routing_enabled,
                kiro_claude_auto_approve_enabled = EXCLUDED.kiro_claude_auto_approve_enabled,
                review_kiro_key_id = EXCLUDED.review_kiro_key_id,
                review_opencode_key_id = EXCLUDED.review_opencode_key_id,
                kiro_image_pruning_enabled = EXCLUDED.kiro_image_pruning_enabled,
                kiro_review_policy = EXCLUDED.kiro_review_policy,
                kiro_sol_pool_fallback = EXCLUDED.kiro_sol_pool_fallback",
        )
        .bind(&route.key_id)
        .bind(&route.route_strategy)
        .bind(&route.fixed_account_name)
        .bind(&route.auto_account_names_json)
        .bind(&route.account_group_id)
        .bind(&route.preferred_pool_strategy)
        .bind(&route.model_name_map_json)
        .bind(route.request_max_concurrency)
        .bind(route.request_min_start_interval_ms)
        .bind(route.moderation_enabled)
        .bind(route.moderation_fallback_enabled)
        .bind(route.kiro_request_validation_enabled)
        .bind(route.kiro_cache_estimation_enabled)
        .bind(route.kiro_zero_cache_debug_enabled)
        .bind(route.kiro_full_request_logging_enabled)
        .bind(route.kiro_remote_media_resolution_enabled)
        .bind(route.kiro_latency_routing_enabled)
        .bind(route.kiro_thinking_guard_enabled)
        .bind(&route.kiro_cache_policy_override_json)
        .bind(&route.kiro_billable_model_multipliers_override_json)
        .bind(&route.kiro_anthropic_upstream_pool_mode)
        .bind(&route.kiro_model_group_preferences_json)
        .bind(&route.kiro_model_channel_preferences_json)
        .bind(route.full_request_logging_enabled)
        .bind(route.kiro_policy_fallback_enabled)
        .bind(&route.kiro_policy_fallback_model)
        .bind(&stored_fallback_json)
        .bind(i32::from(route.cursor_cache_hit_rate_bps))
        .bind(route.reasoning_effort.as_str())
        .bind(route.reasoning_mode.as_str())
        .bind(route.kiro_context_compaction_enabled)
        .bind(route.kiro_low_load_routing_enabled)
        .bind(route.kiro_claude_auto_approve_enabled)
        .bind(&review_kiro_key_id)
        .bind(&review_opencode_key_id)
        .bind(route.kiro_image_pruning_enabled)
        .bind(review_policy)
        .bind(sol_pool_fallback)
        .execute(&mut **tx)
        .await
        .context("upsert key route")?;
        // Rollups are owned by the usage writer. A stale read during a
        // configuration update must never overwrite a concurrent debit.
        sqlx_core::query::query(
            "INSERT INTO llm_key_usage_rollups (key_id, updated_at_ms) VALUES ($1, $2)
             ON CONFLICT(key_id) DO NOTHING",
        )
        .bind(&key.key_id)
        .bind(key.updated_at_ms)
        .execute(&mut **tx)
        .await
        .context("initialize key usage")?;
        Ok(())
    }

    /// Key issuance and approval must share the caller's transaction.
    pub(super) async fn insert_new_key(
        tx: &mut sqlx_postgres::PgTransaction<'_>,
        key: &NewAdminKey,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            key.cursor_cache_hit_rate_bps <= 10_000,
            "cursor_cache_hit_rate_bps must be between 0 and 10000"
        );
        let key_record = KeyRecord {
            key_id: key.id.clone(),
            name: key.name.clone(),
            secret: key.secret.clone(),
            key_hash: key.key_hash.clone(),
            status: core_store::KEY_STATUS_ACTIVE.to_string(),
            provider_type: key.provider_type.clone(),
            protocol_family: key.protocol_family.clone(),
            public_visible: key.public_visible,
            quota_billable_limit: key.quota_billable_limit as i64,
            created_at_ms: key.created_at_ms,
            updated_at_ms: key.created_at_ms,
        };
        let route = KeyRouteConfig {
            key_id: key.id.clone(),
            route_strategy: None,
            fixed_account_name: None,
            auto_account_names_json: None,
            account_group_id: None,
            preferred_pool_strategy: core_store::default_kiro_pool_strategy(),
            model_name_map_json: None,
            kiro_model_group_preferences_json: Some("{}".to_string()),
            kiro_model_channel_preferences_json: Some("{}".to_string()),
            request_max_concurrency: key.request_max_concurrency.map(|value| value as i64),
            request_min_start_interval_ms: key
                .request_min_start_interval_ms
                .map(|value| value as i64),
            moderation_enabled: true,
            moderation_fallback_enabled: false,
            fallback: key.fallback.clone(),
            cursor_cache_hit_rate_bps: key.cursor_cache_hit_rate_bps,
            reasoning_effort: key.reasoning_effort,
            reasoning_mode: key.reasoning_mode,
            full_request_logging_enabled: false,
            kiro_request_validation_enabled: true,
            kiro_cache_estimation_enabled: true,
            kiro_zero_cache_debug_enabled: false,
            kiro_full_request_logging_enabled: false,
            kiro_policy_fallback_enabled: false,
            kiro_policy_fallback_model: core_store::default_kiro_policy_fallback_model(),
            kiro_remote_media_resolution_enabled: false,
            kiro_latency_routing_enabled: true,
            kiro_thinking_guard_enabled: false,
            kiro_context_compaction_enabled: key.kiro_context_compaction_enabled,
            kiro_claude_auto_approve_enabled: key.kiro_claude_auto_approve_enabled,
            kiro_image_pruning_enabled: key.kiro_image_pruning_enabled,
            kiro_low_load_routing_enabled: key.kiro_low_load_routing_enabled,
            kiro_cache_policy_override_json: None,
            kiro_billable_model_multipliers_override_json: None,
            kiro_anthropic_upstream_pool_mode: core_store::default_anthropic_upstream_pool_mode(),
        };
        Self::write_key(tx, &key_record, &route, true).await
    }

    pub(super) async fn publish_key_change(&self, bundle: &KeyBundle) {
        self.apply_local_key_upsert(bundle);
        // The committed bundle already carries the exact hash; avoid an
        // otherwise redundant lookup before invalidating the bearer entry.
        self.invalidate_authenticated_key_cache_by_hashes(std::slice::from_ref(
            &bundle.key.key_hash,
        ))
        .await;
        self.invalidate_request_snapshot_cache(&bundle.key.provider_type, &bundle.key.key_id)
            .await;
        self.bump_dispatch_generation(&bundle.key.provider_type)
            .await;
    }

    pub(super) async fn publish_created_key(&self, id: &str) -> anyhow::Result<AdminKey> {
        let created = self
            .load_key_bundle_by_id(id)
            .await?
            .context("created postgres admin key disappeared")?;
        self.apply_local_key_upsert(&created);
        self.bump_dispatch_generation(&created.key.provider_type)
            .await;
        Ok(admin_key_from_bundle(&created))
    }
}
impl AdminKeyStore for PostgresControlRepository {
    async fn list_admin_keys(&self) -> anyhow::Result<Vec<AdminKey>> {
        Ok(self
            .list_key_bundles()
            .await?
            .iter()
            .map(admin_key_from_bundle)
            .collect())
    }

    async fn get_admin_key(&self, key_id: &str) -> anyhow::Result<Option<AdminKey>> {
        Ok(self
            .load_key_bundle_by_id(key_id)
            .await?
            .map(|bundle| admin_key_from_bundle(&bundle)))
    }

    async fn list_admin_keys_page(
        &self,
        provider_type: Option<&str>,
        page: AdminPageRequest,
    ) -> anyhow::Result<AdminKeysPage> {
        self.list_key_bundles_page(provider_type, page).await
    }

    async fn list_admin_keys_filtered_page(
        &self,
        provider_type: Option<&str>,
        query: &AdminKeyPageQuery,
        page: AdminPageRequest,
    ) -> anyhow::Result<AdminKeysPage> {
        if provider_type == Some(core_store::PROVIDER_KIRO)
            && query == &AdminKeyPageQuery::default()
        {
            return self
                .list_kiro_key_bundles_page_with_candidate_summaries(page)
                .await;
        }
        self.ensure_connection_alive()?;
        let provider = provider_type.map(str::to_string);
        let search = query
            .search
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_ascii_lowercase);
        let total = self
            .client
            .query_one(
                "SELECT COUNT(*)
                 FROM llm_keys k
                 WHERE k.provider_type IN ('kiro', 'cursor', 'opencode') AND ($1::text IS NULL OR k.provider_type = $1)
                   AND ($2::text IS NULL
                        OR strpos(lower(k.key_id), $2) > 0
                        OR strpos(lower(k.name), $2) > 0
                        OR strpos(lower(k.provider_type), $2) > 0
                        OR strpos(lower(k.status), $2) > 0)
                   AND ($3::boolean = FALSE OR k.status <> 'disabled')",
                &[&provider, &search, &query.active_only],
            )
            .await
            .context("count postgres filtered key bundles page")?
            .get::<_, i64>(0)
            .max(0) as usize;
        let order_by = match query.sort {
            AdminKeySortMode::Newest => "k.created_at_ms DESC, k.key_id DESC",
            AdminKeySortMode::QuotaAsc => {
                "(k.quota_billable_limit - COALESCE(u.billable_tokens, 0)) ASC, k.created_at_ms \
                 DESC, k.key_id DESC"
            },
            AdminKeySortMode::QuotaDesc => {
                "(k.quota_billable_limit - COALESCE(u.billable_tokens, 0)) DESC, k.created_at_ms \
                 DESC, k.key_id DESC"
            },
            AdminKeySortMode::UsageAsc => {
                "COALESCE(u.credit_total, '0') ASC, k.created_at_ms DESC, k.key_id DESC"
            },
            AdminKeySortMode::UsageDesc => {
                "COALESCE(u.credit_total, '0') DESC, k.created_at_ms DESC, k.key_id DESC"
            },
        };
        let sql = format!(
            "SELECT {KEY_COLUMNS}
                 FROM llm_keys k
             LEFT JOIN llm_key_route_config r ON r.key_id = k.key_id
             LEFT JOIN llm_key_usage_rollups u ON u.key_id = k.key_id
             WHERE k.provider_type IN ('kiro', 'cursor', 'opencode') AND ($1::text IS NULL OR \
             k.provider_type = $1)
               AND ($2::text IS NULL
                    OR strpos(lower(k.key_id), $2) > 0
                    OR strpos(lower(k.name), $2) > 0
                    OR strpos(lower(k.provider_type), $2) > 0
                    OR strpos(lower(k.status), $2) > 0)
               AND ($3::boolean = FALSE OR k.status <> 'disabled')
             ORDER BY {order_by}
             LIMIT $4 OFFSET $5"
        );
        let rows = self
            .client
            .query(sql.as_str(), &[
                &provider,
                &search,
                &query.active_only,
                &(page.limit.max(1) as i64),
                &(page.offset as i64),
            ])
            .await
            .context("list postgres filtered key bundles page")?;
        let keys = rows
            .into_iter()
            .map(decode_key_bundle_row)
            .map(|bundle| bundle.map(|bundle| admin_key_from_bundle(&bundle)))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let summary = self.admin_keys_summary(provider_type).await?;
        Ok(AdminKeysPage {
            has_more: page.has_more(keys.len(), total),
            keys,
            summary,
            total,
            limit: page.limit.max(1),
            offset: page.offset,
        })
    }

    async fn find_admin_key_referencing_account_group(
        &self,
        provider_type: &str,
        group_id: &str,
    ) -> anyhow::Result<Option<AdminKey>> {
        self.find_key_referencing_account_group(provider_type, group_id)
            .await
    }

    async fn create_admin_key(&self, key: NewAdminKey) -> anyhow::Result<AdminKey> {
        let mut tx = self
            .client
            .pool
            .begin()
            .await
            .context("begin key creation")?;
        Self::insert_new_key(&mut tx, &key).await?;
        tx.commit().await.context("commit key creation")?;
        self.publish_created_key(&key.id).await
    }

    async fn patch_admin_key(
        &self,
        key_id: &str,
        patch: AdminKeyPatch,
    ) -> anyhow::Result<Option<AdminKey>> {
        let Some(mut bundle) = self.load_key_bundle_by_id(key_id).await? else {
            return Ok(None);
        };
        if let Some(name) = patch.name.as_ref() {
            bundle.key.name = name.clone();
        }
        if let Some(status) = patch.status.as_ref() {
            bundle.key.status = status.clone();
        }
        if let Some(public_visible) = patch.public_visible {
            bundle.key.public_visible = public_visible;
        }
        if let Some(limit) = patch.quota_billable_limit {
            bundle.key.quota_billable_limit = limit as i64;
        }
        if let Some(value) = patch.route_strategy.as_ref() {
            bundle.route.route_strategy = value.clone();
        }
        if let Some(value) = patch.preferred_pool_strategy.as_ref() {
            bundle.route.preferred_pool_strategy = value.clone();
        }
        if let Some(value) = patch.account_group_id.as_ref() {
            bundle.route.account_group_id = value.clone();
        }
        if let Some(value) = patch.fixed_account_name.as_ref() {
            bundle.route.fixed_account_name = value.clone();
        }
        if let Some(value) = patch.auto_account_names.as_ref() {
            bundle.route.auto_account_names_json = value
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .context("serialize postgres auto account names")?;
        }
        if let Some(value) = patch.model_name_map.as_ref() {
            bundle.route.model_name_map_json = value
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .context("serialize postgres model name map")?;
        }
        if let Some(value) = patch.kiro_model_group_preferences.as_ref() {
            bundle.route.kiro_model_group_preferences_json = Some(
                serde_json::to_string(value)
                    .context("serialize postgres kiro model group preferences")?,
            );
        }
        if let Some(value) = patch.kiro_model_channel_preferences.as_ref() {
            bundle.route.kiro_model_channel_preferences_json = Some(
                serde_json::to_string(value)
                    .context("serialize postgres kiro model channel preferences")?,
            );
        }
        if let Some(value) = patch.request_max_concurrency {
            bundle.route.request_max_concurrency = value.map(|value| value as i64);
        }
        if let Some(value) = patch.request_min_start_interval_ms {
            bundle.route.request_min_start_interval_ms = value.map(|value| value as i64);
        }
        if let Some(value) = patch.moderation_enabled {
            bundle.route.moderation_enabled = value;
        }
        if let Some(value) = patch.reasoning_mode {
            bundle.route.reasoning_mode = value;
        }
        if let Some(value) = patch.reasoning_effort {
            bundle.route.reasoning_effort = value;
        }
        if let Some(value) = patch.cursor_cache_hit_rate_bps {
            anyhow::ensure!(
                value <= 10_000,
                "cursor_cache_hit_rate_bps must be between 0 and 10000"
            );
            bundle.route.cursor_cache_hit_rate_bps = value;
        }
        if let Some(value) = patch.fallback {
            anyhow::ensure!(
                bundle.key.provider_type == core_store::PROVIDER_KIRO,
                "fallback is only supported for Kiro keys"
            );
            bundle.route.fallback = value.normalize().map_err(anyhow::Error::msg)?;
        }
        if let Some(value) = patch.moderation_fallback_enabled {
            bundle.route.moderation_fallback_enabled = value;
        }
        if let Some(value) = patch.full_request_logging_enabled {
            bundle.route.full_request_logging_enabled = value;
        }
        if let Some(value) = patch.kiro_request_validation_enabled {
            bundle.route.kiro_request_validation_enabled = value;
        }
        if let Some(value) = patch.kiro_cache_estimation_enabled {
            bundle.route.kiro_cache_estimation_enabled = value;
        }
        if let Some(value) = patch.kiro_zero_cache_debug_enabled {
            bundle.route.kiro_zero_cache_debug_enabled = value;
        }
        if let Some(value) = patch.kiro_full_request_logging_enabled {
            bundle.route.kiro_full_request_logging_enabled = value;
        }
        if let Some(value) = patch.kiro_policy_fallback_enabled {
            bundle.route.kiro_policy_fallback_enabled = value;
        }
        if let Some(value) = patch.kiro_policy_fallback_model.as_ref() {
            bundle.route.kiro_policy_fallback_model.clone_from(value);
        }
        if let Some(value) = patch.kiro_remote_media_resolution_enabled {
            bundle.route.kiro_remote_media_resolution_enabled = value;
        }
        if let Some(value) = patch.kiro_latency_routing_enabled {
            bundle.route.kiro_latency_routing_enabled = value;
        }
        if let Some(value) = patch.kiro_low_load_routing_enabled {
            bundle.route.kiro_low_load_routing_enabled = value;
        }
        if let Some(value) = patch.kiro_context_compaction_enabled {
            bundle.route.kiro_context_compaction_enabled = value;
        }
        if let Some(value) = patch.kiro_image_pruning_enabled {
            bundle.route.kiro_image_pruning_enabled = value;
        }
        if let Some(value) = patch.kiro_claude_auto_approve_enabled {
            bundle.route.kiro_claude_auto_approve_enabled = value;
        }
        if let Some(value) = patch.kiro_thinking_guard_enabled {
            bundle.route.kiro_thinking_guard_enabled = value;
        }
        if let Some(value) = patch.kiro_anthropic_upstream_pool_mode.as_ref() {
            bundle.route.kiro_anthropic_upstream_pool_mode = value.clone();
        }
        if let Some(value) = patch.kiro_cache_policy_override_json.as_ref() {
            bundle.route.kiro_cache_policy_override_json = value.clone();
        }
        if let Some(value) = patch.kiro_billable_model_multipliers_override_json.as_ref() {
            bundle.route.kiro_billable_model_multipliers_override_json = value.clone();
        }
        bundle.key.updated_at_ms = patch.updated_at_ms;
        self.save_key_settings(&bundle.key, &bundle.route).await?;
        self.publish_key_change(&bundle).await;
        Ok(Some(admin_key_from_bundle(&bundle)))
    }

    async fn delete_admin_key(&self, key_id: &str) -> anyhow::Result<Option<AdminKey>> {
        let Some(bundle) = self.load_key_bundle_by_id(key_id).await? else {
            return Ok(None);
        };
        self.ensure_connection_alive()?;
        self.client
            .execute("DELETE FROM llm_keys WHERE key_id = $1", &[&key_id])
            .await
            .context("delete postgres admin key")?;
        self.apply_local_key_delete(&bundle);
        // The row is already gone, so invalidating by id can no longer recover
        // its hash. Use the pre-delete bundle to remove the bearer lookup.
        self.invalidate_authenticated_key_cache_by_hashes(std::slice::from_ref(
            &bundle.key.key_hash,
        ))
        .await;
        self.invalidate_request_snapshot_cache(&bundle.key.provider_type, &bundle.key.key_id)
            .await;
        self.bump_dispatch_generation(&bundle.key.provider_type)
            .await;
        Ok(Some(admin_key_from_bundle(&bundle)))
    }
}
