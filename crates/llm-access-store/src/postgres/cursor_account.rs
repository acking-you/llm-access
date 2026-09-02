//! Managed Cursor account CRUD and request-route resolution.

use anyhow::Context;
use async_trait::async_trait;
use llm_access_core::{
    provider::RouteStrategy,
    store::{
        self as core_store, AdminCursorAccount, AdminCursorAccountPatch, AdminCursorAccountStore,
        AuthenticatedKey, CursorUpstream, NewAdminCursorAccount, ProviderCursorRoute,
    },
};

use super::{proxy_support::resolve_provider_proxy_config_from_context, PostgresControlRepository};

#[derive(Debug, Clone)]
struct CursorAccountRecord {
    name: String,
    upstream_provider: CursorUpstream,
    label: Option<String>,
    email: Option<String>,
    user_id: Option<String>,
    status: String,
    source: String,
    auth_json: String,
    request_max_concurrency: Option<i64>,
    request_min_start_interval_ms: Option<i64>,
    request_rpm_limit: i64,
    proxy_mode: String,
    proxy_config_id: Option<String>,
    last_error: Option<String>,
    created_at_ms: i64,
    updated_at_ms: i64,
}

impl PostgresControlRepository {
    async fn list_cursor_account_records(&self) -> anyhow::Result<Vec<CursorAccountRecord>> {
        self.ensure_connection_alive()?;
        let rows = self
            .client
            .query(
                "SELECT account_id, upstream_provider, label, email, user_id, status, source,
                        auth_json::text,
                        request_max_concurrency, request_min_start_interval_ms,
                        request_rpm_limit, proxy_mode, proxy_config_id, last_error,
                        created_at_ms, updated_at_ms
                 FROM llm_cursor_accounts
                 ORDER BY lower(COALESCE(label, email, account_id)), account_id",
                &[],
            )
            .await
            .context("list postgres Cursor accounts")?;
        Ok(rows.into_iter().map(decode_cursor_account).collect())
    }

    async fn get_cursor_account_record(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<CursorAccountRecord>> {
        self.ensure_connection_alive()?;
        let row = self
            .client
            .query_opt(
                "SELECT account_id, upstream_provider, label, email, user_id, status, source,
                        auth_json::text,
                        request_max_concurrency, request_min_start_interval_ms,
                        request_rpm_limit, proxy_mode, proxy_config_id, last_error,
                        created_at_ms, updated_at_ms
                 FROM llm_cursor_accounts
                 WHERE account_id = $1",
                &[&name],
            )
            .await
            .context("load postgres Cursor account")?;
        Ok(row.map(decode_cursor_account))
    }

    async fn upsert_cursor_account_record(
        &self,
        record: &CursorAccountRecord,
    ) -> anyhow::Result<()> {
        self.ensure_connection_alive()?;
        self.client
            .execute(
                "INSERT INTO llm_cursor_accounts (
                    account_id, upstream_provider, label, email, user_id, source, auth_json,
                    status, request_max_concurrency, request_min_start_interval_ms,
                    request_rpm_limit, proxy_mode, proxy_config_id, last_error,
                    created_at_ms, updated_at_ms
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, $10, $11, $12, $13,
                           $14, $15, $16)
                 ON CONFLICT(account_id) DO UPDATE SET
                    upstream_provider = EXCLUDED.upstream_provider,
                    label = EXCLUDED.label,
                    email = EXCLUDED.email,
                    user_id = EXCLUDED.user_id,
                    source = EXCLUDED.source,
                    auth_json = EXCLUDED.auth_json,
                    status = EXCLUDED.status,
                    request_max_concurrency = EXCLUDED.request_max_concurrency,
                    request_min_start_interval_ms = EXCLUDED.request_min_start_interval_ms,
                    request_rpm_limit = EXCLUDED.request_rpm_limit,
                    proxy_mode = EXCLUDED.proxy_mode,
                    proxy_config_id = EXCLUDED.proxy_config_id,
                    last_error = EXCLUDED.last_error,
                    updated_at_ms = EXCLUDED.updated_at_ms",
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
                    &record.created_at_ms,
                    &record.updated_at_ms,
                ],
            )
            .await
            .context("upsert postgres Cursor account")?;
        Ok(())
    }
}

#[async_trait]
impl AdminCursorAccountStore for PostgresControlRepository {
    async fn list_admin_cursor_accounts(&self) -> anyhow::Result<Vec<AdminCursorAccount>> {
        Ok(self
            .list_cursor_account_records()
            .await?
            .iter()
            .map(admin_cursor_account)
            .collect())
    }

    async fn get_admin_cursor_account(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<AdminCursorAccount>> {
        Ok(self
            .get_cursor_account_record(name)
            .await?
            .as_ref()
            .map(admin_cursor_account))
    }

    async fn create_admin_cursor_account(
        &self,
        account: NewAdminCursorAccount,
    ) -> anyhow::Result<AdminCursorAccount> {
        let record = CursorAccountRecord {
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
            proxy_mode: account.proxy_mode,
            proxy_config_id: account.proxy_config_id,
            last_error: None,
            created_at_ms: account.created_at_ms,
            updated_at_ms: account.created_at_ms,
        };
        self.upsert_cursor_account_record(&record).await?;
        Ok(admin_cursor_account(&record))
    }

    async fn patch_admin_cursor_account(
        &self,
        name: &str,
        patch: AdminCursorAccountPatch,
    ) -> anyhow::Result<Option<AdminCursorAccount>> {
        let Some(mut record) = self.get_cursor_account_record(name).await? else {
            return Ok(None);
        };
        if let Some(label) = patch.label {
            record.label = label;
        }
        if let Some(email) = patch.email {
            record.email = email;
        }
        if let Some(user_id) = patch.user_id {
            record.user_id = user_id;
        }
        if let Some(status) = patch.status {
            record.status = status;
        }
        if let Some(auth_json) = patch.auth_json {
            record.auth_json = auth_json;
        }
        if let Some(limit) = patch.request_max_concurrency {
            record.request_max_concurrency = limit.map(|value| value as i64);
        }
        if let Some(interval) = patch.request_min_start_interval_ms {
            record.request_min_start_interval_ms = interval.map(|value| value as i64);
        }
        if let Some(rpm) = patch.request_rpm_limit {
            record.request_rpm_limit = rpm as i64;
        }
        if let Some(proxy_mode) = patch.proxy_mode {
            record.proxy_mode = proxy_mode;
        }
        if let Some(proxy) = patch.proxy_config_id {
            record.proxy_config_id = proxy;
        }
        if let Some(last_error) = patch.last_error {
            record.last_error = last_error;
        }
        record.updated_at_ms = patch.updated_at_ms;
        self.upsert_cursor_account_record(&record).await?;
        Ok(Some(admin_cursor_account(&record)))
    }

    async fn delete_admin_cursor_account(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<AdminCursorAccount>> {
        let Some(record) = self.get_cursor_account_record(name).await? else {
            return Ok(None);
        };
        self.ensure_connection_alive()?;
        self.client
            .execute("DELETE FROM llm_cursor_accounts WHERE account_id = $1", &[&name])
            .await
            .context("delete postgres Cursor account")?;
        Ok(Some(admin_cursor_account(&record)))
    }
}

impl PostgresControlRepository {
    pub(super) async fn resolve_cursor_routes(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ProviderCursorRoute>> {
        if key.provider_type != core_store::PROVIDER_CURSOR {
            return Ok(Vec::new());
        }
        let Some(bundle) = self.load_key_bundle_by_id(&key.key_id).await? else {
            return Ok(Vec::new());
        };
        let records = self
            .list_cursor_account_records()
            .await?
            .into_iter()
            .filter(|account| account.status == core_store::KEY_STATUS_ACTIVE)
            .collect::<Vec<_>>();
        let defaults = records
            .iter()
            .map(|account| account.name.clone())
            .collect::<Vec<_>>();
        let selected = self
            .resolve_route_account_names(core_store::PROVIDER_CURSOR, &bundle.route, defaults)
            .await?;
        let route_strategy_at_event = match bundle.route.route_strategy.as_deref() {
            Some("fixed") => RouteStrategy::Fixed,
            _ => RouteStrategy::Auto,
        };
        let proxy_context = self
            .load_provider_proxy_resolution_context(core_store::PROVIDER_CURSOR)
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
            routes.push(ProviderCursorRoute {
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

fn decode_cursor_account(row: super::PgRow) -> CursorAccountRecord {
    CursorAccountRecord {
        name: row.get(0),
        upstream_provider: CursorUpstream::from_storage_str(row.get::<_, String>(1).as_str())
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
        created_at_ms: row.get(14),
        updated_at_ms: row.get(15),
    }
}

fn admin_cursor_account(record: &CursorAccountRecord) -> AdminCursorAccount {
    let has_access_token = serde_json::from_str::<serde_json::Value>(&record.auth_json)
        .ok()
        .and_then(|value| {
            ["accessToken", "access_token", "access"]
                .into_iter()
                .find_map(|key| value.get(key)?.as_str().map(str::to_owned))
        })
        .is_some_and(|token| !token.trim().is_empty());
    AdminCursorAccount {
        name: record.name.clone(),
        upstream_provider: record.upstream_provider,
        label: record.label.clone(),
        email: record.email.clone(),
        user_id: record.user_id.clone(),
        status: record.status.clone(),
        source: record.source.clone(),
        has_access_token,
        request_max_concurrency: optional_u64(record.request_max_concurrency),
        request_min_start_interval_ms: optional_u64(record.request_min_start_interval_ms),
        request_rpm_limit: u64::try_from(record.request_rpm_limit)
            .unwrap_or(core_store::DEFAULT_CURSOR_REQUEST_RPM_LIMIT),
        proxy_mode: record.proxy_mode.clone(),
        proxy_config_id: record.proxy_config_id.clone(),
        last_error: record.last_error.clone(),
        created_at_ms: record.created_at_ms,
        updated_at_ms: record.updated_at_ms,
    }
}

fn optional_u64(value: Option<i64>) -> Option<u64> {
    value.and_then(|value| u64::try_from(value).ok())
}
