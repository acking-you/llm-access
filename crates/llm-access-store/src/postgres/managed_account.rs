//! Scoped managed-account CRUD and request-route resolution.

use anyhow::Context;
use llm_access_core::{
    provider::RouteStrategy,
    store::{
        self as core_store, native::ManagedAccountStore, AuthenticatedKey, ManagedAccount,
        ManagedAccountCredential, ManagedAccountPatch, ManagedAccountProvider, ManagedAccountRoute,
        ManagedAccountSnapshot, NewManagedAccount,
    },
};

use super::{proxy_support::resolve_provider_proxy_config_from_context, PostgresControlRepository};

#[derive(Debug, Clone)]
struct ManagedAccountRecord {
    name: String,
    upstream_provider: ManagedAccountProvider,
    label: Option<String>,
    email: Option<String>,
    user_id: Option<String>,
    status: String,
    source: String,
    auth_json: String,
    request_max_concurrency: Option<i64>,
    request_min_start_interval_ms: Option<i64>,
    request_rpm_limit: i64,
    auto_reset_rate_limit_enabled: bool,
    auto_reset_rate_limit_threshold_percent: i64,
    proxy_mode: String,
    proxy_config_id: Option<String>,
    last_error: Option<String>,
    upstream_snapshot_json: Option<String>,
    upstream_snapshot_at_ms: Option<i64>,
    upstream_snapshot_error: Option<String>,
    created_at_ms: i64,
    updated_at_ms: i64,
}

impl PostgresControlRepository {
    /// Narrow compare-and-set for the Grok Build dashboard. A renamed,
    /// reauthenticated or concurrently edited row must be inspected again.
    pub async fn update_grok_policy(
        &self,
        name: &str,
        expected_ms: i64,
        rpm: Option<u64>,
        status: Option<&str>,
        now_ms: i64,
    ) -> anyhow::Result<bool> {
        anyhow::ensure!(
            self.managed_account_scope
                .allows(ManagedAccountProvider::Grok),
            "Grok is outside this scope"
        );
        anyhow::ensure!(rpm.is_some() || status.is_some(), "empty Grok policy");
        anyhow::ensure!(
            rpm != Some(0) && matches!(status, None | Some("active" | "disabled")),
            "invalid Grok policy"
        );
        let rpm = rpm.map(i64::try_from).transpose()?;
        let status = status.map(str::to_owned);
        let changed = self
            .client
            .query_opt(
                "UPDATE llm_managed_accounts SET request_rpm_limit = COALESCE($3, \
                 request_rpm_limit),
                    status = COALESCE($4, status), updated_at_ms = GREATEST($5, updated_at_ms + 1)
              WHERE account_id = $1 AND upstream_provider = 'grok' AND updated_at_ms = $2
              RETURNING account_id",
                &[&name, &expected_ms, &rpm, &status, &now_ms],
            )
            .await?;
        Ok(changed.is_some())
    }

    async fn list_managed_account_records(&self) -> anyhow::Result<Vec<ManagedAccountRecord>> {
        self.ensure_connection_alive()?;
        let rows = self
            .client
            .query(
                "SELECT account_id, upstream_provider, label, email, user_id, status, source,
                        auth_json::text,
                        request_max_concurrency, request_min_start_interval_ms,
                        request_rpm_limit, proxy_mode, proxy_config_id, last_error,
                        upstream_snapshot_json::text, upstream_snapshot_at_ms,
                        upstream_snapshot_error,
                        created_at_ms, updated_at_ms,
                        auto_reset_rate_limit_enabled, auto_reset_rate_limit_threshold_percent
                 FROM llm_managed_accounts
                 WHERE upstream_provider = ANY(string_to_array($1, ','))
                 ORDER BY lower(COALESCE(label, email, account_id)), account_id",
                &[&self.managed_account_providers()],
            )
            .await
            .context("list postgres Cursor accounts")?;
        Ok(rows.into_iter().map(decode_managed_account).collect())
    }

    async fn get_managed_account_record(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<ManagedAccountRecord>> {
        self.ensure_connection_alive()?;
        let row = self
            .client
            .query_opt(
                "SELECT account_id, upstream_provider, label, email, user_id, status, source,
                        auth_json::text,
                        request_max_concurrency, request_min_start_interval_ms,
                        request_rpm_limit, proxy_mode, proxy_config_id, last_error,
                        upstream_snapshot_json::text, upstream_snapshot_at_ms,
                        upstream_snapshot_error,
                        created_at_ms, updated_at_ms,
                        auto_reset_rate_limit_enabled, auto_reset_rate_limit_threshold_percent
                 FROM llm_managed_accounts
                 WHERE account_id = $1 AND upstream_provider = ANY(string_to_array($2, ','))",
                &[&name, &self.managed_account_providers()],
            )
            .await
            .context("load postgres Cursor account")?;
        Ok(row.map(decode_managed_account))
    }

    async fn upsert_managed_account_record(
        &self,
        record: &ManagedAccountRecord,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.managed_account_scope.allows(record.upstream_provider),
            "account provider is outside this scope"
        );
        self.ensure_connection_alive()?;
        let affected = self
            .client
            .execute(
                "INSERT INTO llm_managed_accounts (
                    account_id, upstream_provider, label, email, user_id, source, auth_json,
                    status, request_max_concurrency, request_min_start_interval_ms,
                    request_rpm_limit, proxy_mode, proxy_config_id, last_error,
                    upstream_snapshot_json, upstream_snapshot_at_ms, upstream_snapshot_error,
                    created_at_ms, updated_at_ms
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, $10, $11, $12, $13,
                           $14, $15::jsonb, $16, $17, $18, $19)
                 ON CONFLICT(account_id) DO UPDATE SET
                    upstream_provider = EXCLUDED.upstream_provider,
                    label = EXCLUDED.label,
                    email = EXCLUDED.email,
                    user_id = EXCLUDED.user_id,
                    source = EXCLUDED.source,
                    auth_json = llm_capture_account_oauth(EXCLUDED.upstream_provider,
                        llm_managed_accounts.account_id, llm_managed_accounts.auth_json,
                        EXCLUDED.auth_json, EXCLUDED.updated_at_ms),
                    status = EXCLUDED.status,
                    request_max_concurrency = EXCLUDED.request_max_concurrency,
                    request_min_start_interval_ms = EXCLUDED.request_min_start_interval_ms,
                    request_rpm_limit = EXCLUDED.request_rpm_limit,
                    proxy_mode = EXCLUDED.proxy_mode,
                    proxy_config_id = EXCLUDED.proxy_config_id,
                    last_error = EXCLUDED.last_error,
                    upstream_snapshot_json = EXCLUDED.upstream_snapshot_json,
                    upstream_snapshot_at_ms = EXCLUDED.upstream_snapshot_at_ms,
                    upstream_snapshot_error = EXCLUDED.upstream_snapshot_error,
                    updated_at_ms = EXCLUDED.updated_at_ms
                 WHERE llm_managed_accounts.upstream_provider = EXCLUDED.upstream_provider",
                &[
                    &record.name,
                    &record.upstream_provider.as_storage_str(),
                    &record.label,
                    &record.email,
                    &record.user_id,
                    &record.source,
                    &record.auth_json,
                    &record.status,
                    &record.request_max_concurrency,
                    &record.request_min_start_interval_ms,
                    &record.request_rpm_limit,
                    &record.proxy_mode,
                    &record.proxy_config_id,
                    &record.last_error,
                    &record.upstream_snapshot_json,
                    &record.upstream_snapshot_at_ms,
                    &record.upstream_snapshot_error,
                    &record.created_at_ms,
                    &record.updated_at_ms,
                ],
            )
            .await
            .context("upsert postgres Cursor account")?;
        anyhow::ensure!(affected == 1, "account name belongs to another provider");
        Ok(())
    }
}

impl ManagedAccountStore for PostgresControlRepository {
    async fn list_managed_accounts(&self) -> anyhow::Result<Vec<ManagedAccount>> {
        Ok(self
            .list_managed_account_records()
            .await?
            .iter()
            .map(managed_account)
            .collect())
    }

    async fn get_managed_account(&self, name: &str) -> anyhow::Result<Option<ManagedAccount>> {
        Ok(self
            .get_managed_account_record(name)
            .await?
            .as_ref()
            .map(managed_account))
    }

    async fn get_managed_account_credential(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<ManagedAccountCredential>> {
        let Some(record) = self.get_managed_account_record(name).await? else {
            return Ok(None);
        };
        let proxy_context = self
            .load_provider_proxy_resolution_context(self.managed_account_scope.provider_type().as_storage_str())
            .await?;
        let proxy = resolve_provider_proxy_config_from_context(
            &record.proxy_mode,
            record.proxy_config_id.as_deref(),
            &proxy_context,
        )?;
        Ok(Some(ManagedAccountCredential {
            name: record.name,
            upstream_provider: record.upstream_provider,
            auth_json: record.auth_json,
            proxy,
        }))
    }

    async fn create_managed_account(
        &self,
        account: NewManagedAccount,
    ) -> anyhow::Result<ManagedAccount> {
        let record = ManagedAccountRecord {
            name: account.name,
            upstream_provider: account.upstream_provider,
            label: account.label,
            email: account.email,
            user_id: account.user_id,
            status: core_store::KEY_STATUS_ACTIVE.to_string(),
            source: account.source,
            auth_json: account.auth_json,
            request_max_concurrency: account.request_max_concurrency.map(|value| value as i64),
            request_min_start_interval_ms: account
                .request_min_start_interval_ms
                .map(|value| value as i64),
            request_rpm_limit: account.request_rpm_limit as i64,
            auto_reset_rate_limit_enabled: false,
            auto_reset_rate_limit_threshold_percent: 3,
            proxy_mode: account.proxy_mode,
            proxy_config_id: account.proxy_config_id,
            last_error: None,
            upstream_snapshot_json: None,
            upstream_snapshot_at_ms: None,
            upstream_snapshot_error: None,
            created_at_ms: account.created_at_ms,
            updated_at_ms: account.created_at_ms,
        };
        self.upsert_managed_account_record(&record).await?;
        self.get_managed_account(&record.name)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Cursor account disappeared after import"))
    }

    async fn patch_managed_account(
        &self,
        name: &str,
        patch: ManagedAccountPatch,
    ) -> anyhow::Result<Option<ManagedAccount>> {
        if let Some(threshold) = patch.auto_reset_rate_limit_threshold_percent {
            anyhow::ensure!(
                (1..=100).contains(&threshold),
                "Grok auto reset threshold must be between 1 and 100"
            );
        }
        let auto_reset_threshold = patch
            .auto_reset_rate_limit_threshold_percent
            .map(|v| v as i64);
        let set_label = patch.label.is_some();
        let label = patch.label.flatten();
        let set_email = patch.email.is_some();
        let email = patch.email.flatten();
        let set_user_id = patch.user_id.is_some();
        let user_id = patch.user_id.flatten();
        let set_status = patch.status.is_some();
        let status = patch.status;
        let set_auth_json = patch.auth_json.is_some();
        let auth_json = patch.auth_json;
        let set_request_max_concurrency = patch.request_max_concurrency.is_some();
        let request_max_concurrency = patch
            .request_max_concurrency
            .flatten()
            .map(|value| value as i64);
        let set_request_min_start_interval_ms = patch.request_min_start_interval_ms.is_some();
        let request_min_start_interval_ms = patch
            .request_min_start_interval_ms
            .flatten()
            .map(|value| value as i64);
        let set_request_rpm_limit = patch.request_rpm_limit.is_some();
        let request_rpm_limit = patch.request_rpm_limit.map(|value| value as i64);
        let set_proxy_mode = patch.proxy_mode.is_some();
        let proxy_mode = patch.proxy_mode;
        let set_proxy_config_id = patch.proxy_config_id.is_some();
        let proxy_config_id = patch.proxy_config_id.flatten();
        let set_last_error = patch.last_error.is_some();
        let last_error = patch.last_error.flatten();
        let set_upstream_snapshot = patch.upstream_snapshot.is_some();
        let upstream_snapshot_json = patch
            .upstream_snapshot
            .flatten()
            .map(|snapshot| serde_json::to_string(&snapshot))
            .transpose()
            .context("encode Cursor upstream snapshot")?;
        let set_upstream_snapshot_at_ms = patch.upstream_snapshot_at_ms.is_some();
        let upstream_snapshot_at_ms = patch.upstream_snapshot_at_ms.flatten();
        let set_upstream_snapshot_error = patch.upstream_snapshot_error.is_some();
        let upstream_snapshot_error = patch.upstream_snapshot_error.flatten();

        self.ensure_connection_alive()?;
        let row = self
            .client
            .query_opt(
                r#"UPDATE llm_managed_accounts
                 SET label = CASE WHEN $2 THEN $3 ELSE label END,
                     email = CASE WHEN $4 THEN $5 ELSE email END,
                     user_id = CASE WHEN $6 THEN $7 ELSE user_id END,
                     status = CASE WHEN $8 THEN $9 ELSE status END,
                     auth_json = CASE WHEN $10 THEN CASE WHEN $31::jsonb IS NULL
                         THEN llm_capture_account_oauth(upstream_provider, account_id, auth_json,
                             $11::jsonb, $30) ELSE $11::jsonb END ELSE auth_json END,
                     request_max_concurrency = CASE WHEN $12 THEN $13 ELSE request_max_concurrency END,
                     request_min_start_interval_ms = CASE WHEN $14 THEN $15 ELSE request_min_start_interval_ms END,
                     request_rpm_limit = CASE WHEN $16 THEN $17 ELSE request_rpm_limit END,
                     proxy_mode = CASE WHEN $18 THEN $19 ELSE proxy_mode END,
                     proxy_config_id = CASE WHEN $20 THEN $21 ELSE proxy_config_id END,
                     last_error = CASE WHEN $22 THEN $23 ELSE last_error END,
                     upstream_snapshot_json = CASE
                         WHEN $24 THEN $25::jsonb ELSE upstream_snapshot_json END,
                     upstream_snapshot_at_ms = CASE
                         WHEN $26 THEN $27 ELSE upstream_snapshot_at_ms END,
                     upstream_snapshot_error = CASE
                         WHEN $28 THEN $29 ELSE upstream_snapshot_error END,
                     auto_reset_rate_limit_enabled = COALESCE($32, auto_reset_rate_limit_enabled),
                     auto_reset_rate_limit_threshold_percent = COALESCE($33, auto_reset_rate_limit_threshold_percent),
                     updated_at_ms = $30
                 WHERE account_id = $1
                   AND upstream_provider = ANY(string_to_array($34, ','))
                   AND ($31::jsonb IS NULL OR auth_json = $31::jsonb)
                 RETURNING account_id, upstream_provider, label, email, user_id, status, source,
                           auth_json::text, request_max_concurrency,
                           request_min_start_interval_ms, request_rpm_limit, proxy_mode,
                           proxy_config_id, last_error, upstream_snapshot_json::text,
                           upstream_snapshot_at_ms, upstream_snapshot_error,
                           created_at_ms, updated_at_ms,
                           auto_reset_rate_limit_enabled, auto_reset_rate_limit_threshold_percent"#,
                &[
                    &name,
                    &set_label,
                    &label,
                    &set_email,
                    &email,
                    &set_user_id,
                    &user_id,
                    &set_status,
                    &status,
                    &set_auth_json,
                    &auth_json,
                    &set_request_max_concurrency,
                    &request_max_concurrency,
                    &set_request_min_start_interval_ms,
                    &request_min_start_interval_ms,
                    &set_request_rpm_limit,
                    &request_rpm_limit,
                    &set_proxy_mode,
                    &proxy_mode,
                    &set_proxy_config_id,
                    &proxy_config_id,
                    &set_last_error,
                    &last_error,
                    &set_upstream_snapshot,
                    &upstream_snapshot_json,
                    &set_upstream_snapshot_at_ms,
                    &upstream_snapshot_at_ms,
                    &set_upstream_snapshot_error,
                    &upstream_snapshot_error,
                    &patch.updated_at_ms,
                    &patch.expected_auth_json,
                    &patch.auto_reset_rate_limit_enabled,
                    &auto_reset_threshold,
                    &self.managed_account_providers(),
                ],
            )
            .await
            .context("patch postgres Cursor account")?;
        Ok(row.map(|row| managed_account(&decode_managed_account(row))))
    }

    async fn delete_managed_account(&self, name: &str) -> anyhow::Result<Option<ManagedAccount>> {
        let Some(record) = self.get_managed_account_record(name).await? else {
            return Ok(None);
        };
        self.ensure_connection_alive()?;
        self.client
            .execute(
                "DELETE FROM llm_managed_accounts WHERE account_id = $1 AND upstream_provider = \
                 ANY(string_to_array($2, ','))",
                &[&name, &self.managed_account_providers()],
            )
            .await
            .context("delete postgres Cursor account")?;
        Ok(Some(managed_account(&record)))
    }
}

impl PostgresControlRepository {
    pub(super) async fn resolve_cursor_routes(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ManagedAccountRoute>> {
        if ![
            core_store::PROVIDER_CURSOR,
            core_store::PROVIDER_OPENCODE,
        ]
        .contains(&key.provider_type.as_str())
            || (self.managed_account_scope != core_store::AccountScope::All
                && key.provider_type != self.managed_account_scope.provider_type().as_storage_str())
        {
            return Ok(Vec::new());
        }
        let Some(bundle) = self.load_key_bundle_by_id(&key.key_id).await? else {
            return Ok(Vec::new());
        };
        let records = self
            .list_managed_account_records()
            .await?
            .into_iter()
            .filter(|account| {
                account.status == core_store::KEY_STATUS_ACTIVE
                    && match key.provider_type.as_str() {
                        core_store::PROVIDER_CURSOR => matches!(
                            account.upstream_provider,
                            core_store::ManagedAccountProvider::Cursor
                                | core_store::ManagedAccountProvider::Grok
                        ),
                        core_store::PROVIDER_OPENCODE => {
                            account.upstream_provider
                                == core_store::ManagedAccountProvider::Opencode
                        },
                        _ => false,
                    }
            })
            .collect::<Vec<_>>();
        let defaults = records
            .iter()
            .map(|account| account.name.clone())
            .collect::<Vec<_>>();
        let selected = self
            .resolve_route_account_names(&key.provider_type, &bundle.route, defaults)
            .await?;
        let route_strategy_at_event = match bundle.route.route_strategy.as_deref() {
            Some("fixed") => RouteStrategy::Fixed,
            _ => RouteStrategy::Auto,
        };
        let proxy_context = self
            .load_provider_proxy_resolution_context(&key.provider_type)
            .await?;
        let by_name = records
            .into_iter()
            .map(|record| (record.name.clone(), record))
            .collect::<std::collections::HashMap<_, _>>();
        let mut routes = Vec::new();
        for name in selected {
            let Some(record) = by_name.get(&name) else {
                continue;
            };
            let proxy = resolve_provider_proxy_config_from_context(
                &record.proxy_mode,
                record.proxy_config_id.as_deref(),
                &proxy_context,
            )?;
            routes.push(ManagedAccountRoute {
                account_name: record.name.clone(),
                upstream_provider: record.upstream_provider,
                account_group_id_at_event: bundle.route.account_group_id.clone(),
                route_strategy_at_event,
                auth_json: record.auth_json.clone(),
                moderation_enabled: bundle.route.moderation_enabled,
                request_max_concurrency: optional_u64(bundle.route.request_max_concurrency),
                request_min_start_interval_ms: optional_u64(
                    bundle.route.request_min_start_interval_ms,
                ),
                account_request_max_concurrency: optional_u64(record.request_max_concurrency),
                account_request_min_start_interval_ms: optional_u64(
                    record.request_min_start_interval_ms,
                ),
                account_request_rpm_limit: u64::try_from(record.request_rpm_limit)
                    .unwrap_or(core_store::DEFAULT_CURSOR_REQUEST_RPM_LIMIT),
                proxy,
            });
        }
        Ok(routes)
    }
}

fn decode_managed_account(row: super::PgRow) -> ManagedAccountRecord {
    ManagedAccountRecord {
        name: row.get(0),
        upstream_provider: ManagedAccountProvider::from_storage_str(
            row.get::<_, String>(1).as_str(),
        )
        .unwrap_or_default(),
        label: row.get(2),
        email: row.get(3),
        user_id: row.get(4),
        status: row.get(5),
        source: row.get(6),
        auth_json: row.get(7),
        request_max_concurrency: row.get(8),
        request_min_start_interval_ms: row.get(9),
        request_rpm_limit: row.get(10),
        proxy_mode: row.get(11),
        proxy_config_id: row.get(12),
        last_error: row.get(13),
        upstream_snapshot_json: row.get(14),
        upstream_snapshot_at_ms: row.get(15),
        upstream_snapshot_error: row.get(16),
        created_at_ms: row.get(17),
        updated_at_ms: row.get(18),
        auto_reset_rate_limit_enabled: row.get(19),
        auto_reset_rate_limit_threshold_percent: row.get(20),
    }
}

fn managed_account(record: &ManagedAccountRecord) -> ManagedAccount {
    let has_access_token = serde_json::from_str::<serde_json::Value>(&record.auth_json)
        .ok()
        .and_then(|value| {
            ["accessToken", "access_token", "access"]
                .into_iter()
                .find_map(|key| value.get(key)?.as_str().map(str::to_owned))
        })
        .is_some_and(|token| !token.trim().is_empty());
    ManagedAccount {
        name: record.name.clone(),
        upstream_provider: record.upstream_provider,
        label: record.label.clone(),
        email: record.email.clone(),
        user_id: record.user_id.clone(),
        status: record.status.clone(),
        source: record.source.clone(),
        has_access_token,
        auto_reset_rate_limit_enabled: record.auto_reset_rate_limit_enabled,
        auto_reset_rate_limit_threshold_percent: record.auto_reset_rate_limit_threshold_percent
            as u64,
        request_max_concurrency: optional_u64(record.request_max_concurrency),
        request_min_start_interval_ms: optional_u64(record.request_min_start_interval_ms),
        request_rpm_limit: u64::try_from(record.request_rpm_limit)
            .unwrap_or(core_store::DEFAULT_CURSOR_REQUEST_RPM_LIMIT),
        proxy_mode: record.proxy_mode.clone(),
        proxy_config_id: record.proxy_config_id.clone(),
        last_error: record.last_error.clone(),
        upstream_snapshot: record
            .upstream_snapshot_json
            .as_deref()
            .and_then(|value| serde_json::from_str::<ManagedAccountSnapshot>(value).ok()),
        upstream_snapshot_at_ms: record.upstream_snapshot_at_ms,
        upstream_snapshot_error: record.upstream_snapshot_error.clone(),
        created_at_ms: record.created_at_ms,
        updated_at_ms: record.updated_at_ms,
    }
}

fn optional_u64(value: Option<i64>) -> Option<u64> {
    value.and_then(|value| u64::try_from(value).ok())
}
