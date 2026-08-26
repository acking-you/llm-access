//! SQL loaders for Codex/Kiro route-candidate rows and Kiro status-cache parts.
//!
//! These queries are the Postgres source of truth behind request-cache
//! snapshots and account views.
//!
//! ```text
//! list_*_route_candidate_rows            full rebuild / invalidation
//! list_*_route_candidate_rows_by_names   targeted view fill
//! list_*_schedulable_route_candidate_rows
//!     SQL-filter at most 10 currently dispatchable accounts
//!     (waiter timeout / rebuild fail / incomplete fill).
//!     Codex treats a present refresh token as schedulable even when the
//!     access token is empty so fallback can still hydrate and refresh.
//! ```
//!
//! Schedulable filters stay in SQL so the fallback does not pull every row
//! and then drop most of them in Rust.

use std::collections::BTreeMap;

use anyhow::Context;
use llm_access_core::store as core_store;

use super::{
    normalize_manual_usage_limit, CodexRouteCandidateRow, KiroCachedStatusParts,
    KiroRouteCandidateRow, PgRow, PostgresControlRepository,
};

const CODEX_ACCESS_TOKEN_SQL: &str = "COALESCE(
                    auth_json #>> '{tokens,access_token}',
                    auth_json #>> '{tokens,accessToken}',
                    auth_json ->> 'access_token',
                    auth_json ->> 'accessToken'
                )";

const CODEX_REFRESH_TOKEN_SQL: &str = "COALESCE(
                    auth_json #>> '{tokens,refresh_token}',
                    auth_json #>> '{tokens,refreshToken}',
                    auth_json ->> 'refresh_token',
                    auth_json ->> 'refreshToken'
                )";

const CODEX_CANDIDATE_COLUMNS: &str = "account_name, installation_id::text, account_id, status,
                    settings_json::text, last_refresh_at_ms, last_error";

pub(super) const KIRO_DISABLED_SQL: &str = "CASE
                        WHEN jsonb_typeof(a.auth_json -> 'disabled') = 'boolean'
                        THEN (a.auth_json ->> 'disabled')::boolean
                        ELSE FALSE
                    END";

const KIRO_MIN_REMAINING_SQL: &str = "COALESCE(
                        CASE
                            WHEN jsonb_typeof(a.auth_json -> 'minimumRemainingCreditsBeforeBlock')
                                = 'number'
                            THEN (a.auth_json ->> 'minimumRemainingCreditsBeforeBlock')::double
                                precision
                        END,
                        CASE
                            WHEN jsonb_typeof(a.auth_json ->
                                'minimum_remaining_credits_before_block') = 'number'
                            THEN (a.auth_json ->> 'minimum_remaining_credits_before_block')::double
                                precision
                        END,
                        0.0
                    )";

fn kiro_candidate_columns() -> String {
    format!(
        "
                    a.account_name,
                    a.profile_arn,
                    a.user_id,
                    a.status,
                    a.max_concurrency,
                    a.rpm_limit,
                    a.min_start_interval_ms,
                    a.proxy_config_id,
                    a.last_error,
                    {KIRO_DISABLED_SQL},
                    {KIRO_MIN_REMAINING_SQL},
                    CASE
                        WHEN jsonb_typeof(a.auth_json -> 'manualUsageLimit') = 'number'
                        THEN (a.auth_json ->> 'manualUsageLimit')::double precision
                        WHEN jsonb_typeof(a.auth_json -> 'manual_usage_limit') = 'number'
                        THEN (a.auth_json ->> 'manual_usage_limit')::double precision
                        ELSE NULL
                    END,
                    NULLIF(COALESCE(a.auth_json ->> 'profileArn', a.auth_json ->> 'profile_arn'), \
         ''),
                    NULLIF(COALESCE(a.auth_json ->> 'apiRegion', a.auth_json ->> 'api_region',
                        a.auth_json ->> 'region'), ''),
                    NULLIF(COALESCE(a.auth_json ->> 'poolStrategy', a.auth_json ->> \
         'pool_strategy'),
                        ''),
                    NULLIF(COALESCE(a.auth_json ->> 'proxyMode', a.auth_json ->> 'proxy_mode'), \
         ''),
                    NULLIF(COALESCE(a.auth_json ->> 'proxyConfigId', a.auth_json ->>
                        'proxy_config_id'), '')"
    )
}

impl PostgresControlRepository {
    pub(super) async fn list_codex_route_candidate_rows(
        &self,
    ) -> anyhow::Result<Vec<CodexRouteCandidateRow>> {
        self.query_codex_route_candidates(
            &format!(
                "SELECT {CODEX_CANDIDATE_COLUMNS}, {CODEX_ACCESS_TOKEN_SQL}
                 FROM llm_codex_accounts
                 ORDER BY account_name"
            ),
            None,
            "list postgres codex route candidates",
        )
        .await
    }

    pub(super) async fn list_codex_route_candidate_rows_by_names(
        &self,
        account_names: &[String],
    ) -> anyhow::Result<Vec<CodexRouteCandidateRow>> {
        if account_names.is_empty() {
            return Ok(Vec::new());
        }
        self.query_codex_route_candidates(
            &format!(
                "SELECT {CODEX_CANDIDATE_COLUMNS}, {CODEX_ACCESS_TOKEN_SQL}
                 FROM llm_codex_accounts
                 WHERE account_name = ANY($1)
                 ORDER BY account_name"
            ),
            Some(account_names),
            "list postgres codex route candidates by names",
        )
        .await
    }

    pub(super) async fn list_codex_schedulable_route_candidate_rows(
        &self,
        account_names: Option<&[String]>,
        limit: i64,
    ) -> anyhow::Result<Vec<CodexRouteCandidateRow>> {
        if matches!(account_names, Some(names) if names.is_empty()) || limit <= 0 {
            return Ok(Vec::new());
        }
        self.ensure_connection_alive()?;
        let limit = limit.max(1);
        let sql = format!(
            "SELECT {CODEX_CANDIDATE_COLUMNS}, {CODEX_ACCESS_TOKEN_SQL}
                 FROM llm_codex_accounts
                 WHERE status = 'active'
                   AND COALESCE(last_error, '') !~* '(401|unauthorized)'
                   AND (
                       NULLIF(BTRIM({CODEX_ACCESS_TOKEN_SQL}), '') IS NOT NULL
                       OR NULLIF(BTRIM({CODEX_REFRESH_TOKEN_SQL}), '') IS NOT NULL
                   )
                   AND ($1::text[] IS NULL OR account_name = ANY($1))
                 ORDER BY last_refresh_at_ms DESC NULLS LAST, account_name
                 LIMIT $2"
        );
        let names = account_names.map(<[String]>::to_vec);
        let rows = self
            .client
            .query(&sql, &[&names, &limit])
            .await
            .context("list schedulable postgres codex route candidates")?;
        Ok(rows
            .into_iter()
            .map(codex_route_candidate_from_row)
            .collect())
    }

    pub(super) async fn list_kiro_route_candidate_rows(
        &self,
    ) -> anyhow::Result<Vec<KiroRouteCandidateRow>> {
        self.query_kiro_route_candidates(
            &format!(
                "SELECT {}
                 FROM llm_kiro_accounts a
                 ORDER BY a.account_name",
                kiro_candidate_columns()
            ),
            None,
            "list postgres kiro route candidates",
        )
        .await
    }

    pub(super) async fn list_kiro_route_candidate_rows_by_names(
        &self,
        account_names: &[String],
    ) -> anyhow::Result<Vec<KiroRouteCandidateRow>> {
        if account_names.is_empty() {
            return Ok(Vec::new());
        }
        self.query_kiro_route_candidates(
            &format!(
                "SELECT {}
                 FROM llm_kiro_accounts a
                 WHERE a.account_name = ANY($1)
                 ORDER BY a.account_name",
                kiro_candidate_columns()
            ),
            Some(account_names),
            "list postgres kiro route candidates by names",
        )
        .await
    }

    pub(super) async fn list_kiro_schedulable_route_candidate_rows(
        &self,
        account_names: Option<&[String]>,
        limit: i64,
    ) -> anyhow::Result<Vec<KiroRouteCandidateRow>> {
        if matches!(account_names, Some(names) if names.is_empty()) || limit <= 0 {
            return Ok(Vec::new());
        }
        self.ensure_connection_alive()?;
        let limit = limit.max(1);
        let sql = format!(
            "SELECT {}
                 FROM llm_kiro_accounts a
                 LEFT JOIN llm_kiro_status_cache s ON s.account_name = a.account_name
                 WHERE a.status = 'active'
                   AND NOT {KIRO_DISABLED_SQL}
                   AND (
                       s.cache_json IS NULL
                       OR COALESCE(s.cache_json ->> 'status', '') NOT IN (
                           'disabled',
                           'quota_exhausted'
                       )
                   )
                   AND s.balance_json IS NOT NULL
                   AND s.balance_json <> 'null'::jsonb
                   AND COALESCE((s.balance_json ->> 'remaining')::double precision, 0) > 0
                   AND COALESCE((s.balance_json ->> 'remaining')::double precision, 0)
                       > {KIRO_MIN_REMAINING_SQL}
                   AND COALESCE(a.last_error, '') !~* '(401|unauthorized)'
                   AND COALESCE(s.last_error, '') !~* '(401|unauthorized)'
                   AND COALESCE(s.cache_json ->> 'error_message', '') !~* '(401|unauthorized)'
                   AND ($1::text[] IS NULL OR a.account_name = ANY($1))
                 ORDER BY
                   COALESCE((s.balance_json ->> 'remaining')::double precision, 0) DESC,
                   a.account_name
                 LIMIT $2",
            kiro_candidate_columns()
        );
        let names = account_names.map(<[String]>::to_vec);
        let rows = self
            .client
            .query(&sql, &[&names, &limit])
            .await
            .context("list schedulable postgres kiro route candidates")?;
        Ok(rows
            .into_iter()
            .map(kiro_route_candidate_from_row)
            .collect())
    }

    pub(super) async fn list_kiro_cached_status_parts_rows(
        &self,
    ) -> anyhow::Result<BTreeMap<String, KiroCachedStatusParts>> {
        self.query_kiro_cached_status_parts(
            "SELECT account_name, balance_json::text, cache_json::text
                 FROM llm_kiro_status_cache",
            None,
            "list kiro cached status",
        )
        .await
    }

    pub(super) async fn list_kiro_cached_status_parts_rows_by_names(
        &self,
        account_names: &[String],
    ) -> anyhow::Result<BTreeMap<String, KiroCachedStatusParts>> {
        if account_names.is_empty() {
            return Ok(BTreeMap::new());
        }
        self.query_kiro_cached_status_parts(
            "SELECT account_name, balance_json::text, cache_json::text
                 FROM llm_kiro_status_cache
                 WHERE account_name = ANY($1)",
            Some(account_names),
            "list kiro cached status by names",
        )
        .await
    }

    pub(super) async fn get_kiro_cached_status_parts_row(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<KiroCachedStatusParts>> {
        self.ensure_connection_alive()?;
        let row = self
            .client
            .query_opt(
                "SELECT balance_json::text, cache_json::text
                 FROM llm_kiro_status_cache
                 WHERE account_name = $1",
                &[&account_name],
            )
            .await
            .context("load kiro cached status by name")?;
        row.map(kiro_cached_status_parts_from_two_columns)
            .transpose()
    }

    async fn query_codex_route_candidates(
        &self,
        sql: &str,
        names: Option<&[String]>,
        context: &'static str,
    ) -> anyhow::Result<Vec<CodexRouteCandidateRow>> {
        self.ensure_connection_alive()?;
        let rows = if let Some(names) = names {
            self.client.query(sql, &[&names]).await.context(context)?
        } else {
            self.client.query(sql, &[]).await.context(context)?
        };
        Ok(rows
            .into_iter()
            .map(codex_route_candidate_from_row)
            .collect())
    }

    async fn query_kiro_route_candidates(
        &self,
        sql: &str,
        names: Option<&[String]>,
        context: &'static str,
    ) -> anyhow::Result<Vec<KiroRouteCandidateRow>> {
        self.ensure_connection_alive()?;
        let rows = if let Some(names) = names {
            self.client.query(sql, &[&names]).await.context(context)?
        } else {
            self.client.query(sql, &[]).await.context(context)?
        };
        Ok(rows
            .into_iter()
            .map(kiro_route_candidate_from_row)
            .collect())
    }

    async fn query_kiro_cached_status_parts(
        &self,
        sql: &str,
        names: Option<&[String]>,
        context: &'static str,
    ) -> anyhow::Result<BTreeMap<String, KiroCachedStatusParts>> {
        self.ensure_connection_alive()?;
        let rows = if let Some(names) = names {
            self.client.query(sql, &[&names]).await.context(context)?
        } else {
            self.client.query(sql, &[]).await.context(context)?
        };
        let mut status_by_account = BTreeMap::new();
        for row in rows {
            let account_name: String = row.get(0);
            status_by_account
                .insert(account_name, kiro_cached_status_parts_from_json_columns(&row)?);
        }
        Ok(status_by_account)
    }
}

fn codex_route_candidate_from_row(row: PgRow) -> CodexRouteCandidateRow {
    CodexRouteCandidateRow {
        account_name: row.get(0),
        installation_id: row.get(1),
        account_id: row.get(2),
        status: row.get(3),
        settings_json: row.get(4),
        last_refresh_at_ms: row.get(5),
        last_error: row.get(6),
        access_token: row.get(7),
    }
}

fn kiro_route_candidate_from_row(row: PgRow) -> KiroRouteCandidateRow {
    KiroRouteCandidateRow {
        account_name: row.get(0),
        profile_arn: row.get(1),
        user_id: row.get(2),
        status: row.get(3),
        max_concurrency: row.get(4),
        rpm_limit: row.get(5),
        min_start_interval_ms: row.get(6),
        proxy_config_id: row.get(7),
        last_error: row.get(8),
        disabled: row.get(9),
        minimum_remaining_credits_before_block: row.get::<_, f64>(10).max(0.0),
        manual_usage_limit: row
            .get::<_, Option<f64>>(11)
            .and_then(normalize_manual_usage_limit),
        auth_profile_arn: row.get(12),
        api_region: row.get(13),
        pool_strategy: core_store::canonical_kiro_pool_strategy(
            row.get::<_, Option<String>>(14).as_deref(),
        ),
        proxy_mode: row.get(15),
        auth_proxy_config_id: row.get(16),
    }
}

fn kiro_cached_status_parts_from_json_columns(
    row: &PgRow,
) -> anyhow::Result<KiroCachedStatusParts> {
    let balance_json: String = row.get(1);
    let cache_json: String = row.get(2);
    decode_kiro_cached_status_parts(&balance_json, &cache_json)
}

fn kiro_cached_status_parts_from_two_columns(row: PgRow) -> anyhow::Result<KiroCachedStatusParts> {
    let balance_json: String = row.get(0);
    let cache_json: String = row.get(1);
    decode_kiro_cached_status_parts(&balance_json, &cache_json)
}

fn decode_kiro_cached_status_parts(
    balance_json: &str,
    cache_json: &str,
) -> anyhow::Result<KiroCachedStatusParts> {
    let balance = serde_json::from_str(balance_json).context("decode kiro cached balance")?;
    let cache = serde_json::from_str(cache_json).context("decode kiro cached cache view")?;
    Ok((balance, cache))
}
