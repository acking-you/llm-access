//! Postgres control-plane repository for `llm-access`.

use std::{
    collections::BTreeMap,
    env,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

use anyhow::Context;
use async_trait::async_trait;
use llm_access_core::{
    store::{
        self as core_store, AdminKiroBalanceView, AdminKiroCacheView, AdminProxyBinding,
        AdminProxyConfig, AdminProxyEndpointCheck, AnthropicUpstreamChannelUsageDelta,
        AuthenticatedKey, CodexRateLimitStatus, ControlStore, KeyUsageRollupDelta,
    },
    usage::UsageEvent,
};
use sha2::{Digest, Sha256};
use sqlx_core::{
    arguments::Arguments, column::ColumnIndex, decode::Decode, encode::Encode, query::query_with,
    row::Row as SqlxRowTrait, sql_str::AssertSqlSafe, types::Type,
};
use sqlx_postgres::{PgArguments, PgPool, PgPoolOptions, PgRow as SqlxPgRow, Postgres};
use tokio::sync::{Mutex, RwLock};

use crate::request_cache::{RequestCache, RequestCacheConfig};

mod account_usage;
mod anthropic_upstream;
mod cache;
mod cache_account_views;
mod cache_coalesce;
mod cache_convert;
pub(crate) use cache_convert::effective_kiro_cache_policy_json;
mod cache_snapshots;
mod codex_account;
mod codex_reset_credit;
pub(crate) mod codex_routing;
mod config;
mod decode;
mod dispatch;
mod dispatch_apply;
mod grok_reset_credit;
mod managed_account;
pub use dispatch::PostgresDispatchSource;

/// Compatibility helper for the former startup-wait 503.
///
/// The API replica is always attached and lazy-filled; this string is no longer
/// returned on the request path. HTTP handlers still map it if an old error
/// bubbles up.
pub fn is_dispatch_cache_not_ready(err: &anyhow::Error) -> bool {
    err.to_string() == DISPATCH_CACHE_NOT_READY
}
mod groups;
mod json;
mod keys;
mod kiro_account;
mod kiro_credit_usage;
mod kiro_model;
mod model_catalog;
mod moderation;
mod oauth;
mod proxy;
mod proxy_support;
mod public;
mod review;
mod route_candidates;
mod routes;
mod status;
mod usage;

#[cfg(test)]
use proxy_support::resolve_provider_proxy_config_from_context;

trait SqlxBindParam {
    fn add_to(&self, args: &mut PgArguments) -> anyhow::Result<()>;
}

impl<T> SqlxBindParam for T
where
    T: Clone + Send + Sync + for<'q> Encode<'q, Postgres> + Type<Postgres>,
{
    fn add_to(&self, args: &mut PgArguments) -> anyhow::Result<()> {
        args.add(self.clone())
            .map_err(|err| anyhow::anyhow!("encode sqlx postgres bind parameter: {err}"))?;
        Ok(())
    }
}

fn build_pg_arguments(params: &[&(dyn SqlxBindParam + Sync)]) -> anyhow::Result<PgArguments> {
    let mut args = PgArguments::default();
    for param in params {
        param.add_to(&mut args)?;
    }
    Ok(args)
}

struct PgRow(SqlxPgRow);

impl PgRow {
    fn get<'r, I, T>(&'r self, index: I) -> T
    where
        I: ColumnIndex<SqlxPgRow>,
        T: Decode<'r, Postgres> + Type<Postgres>,
    {
        self.0
            .try_get(index)
            .expect("decode sqlx postgres row column")
    }

    fn get_optional_bool(&self, name: &str) -> Option<bool> {
        self.0.try_get::<Option<bool>, _>(name).ok().flatten()
    }

    fn try_get_optional_string(&self, name: &str) -> anyhow::Result<Option<String>> {
        self.0
            .try_get::<Option<String>, _>(name)
            .with_context(|| format!("decode sqlx postgres row column `{name}`"))
    }
}

const POSTGRES_MAX_BIND_PARAMS: usize = 65_535;
const USAGE_ROLLUP_PARAMS_PER_ROW: usize = 9;
const USAGE_ROLLUP_BATCH_ROW_LIMIT: usize = POSTGRES_MAX_BIND_PARAMS / USAGE_ROLLUP_PARAMS_PER_ROW;
const CODEX_STATUS_CACHE_TTL: Duration = Duration::from_secs(10);
/// Missing-view count that switches a stampede fill from "only these names"
/// to "every account for this generation".
const ACCOUNT_VIEW_STAMPEDE_FILL_ALL_THRESHOLD: usize = 16;
/// Bounded SQL fallback used when a cache rebuild waiter times out or fails.
const ROUTE_FALLBACK_ACCOUNT_LIMIT: i64 = 10;

pub(crate) fn elapsed_ms(started: Instant) -> i64 {
    started.elapsed().as_millis().min(i64::MAX as u128) as i64
}

#[derive(Debug, Clone)]
struct CodexRouteCandidateRow {
    account_name: String,
    installation_id: String,
    account_id: Option<String>,
    status: String,
    settings_json: String,
    last_refresh_at_ms: Option<i64>,
    last_error: Option<String>,
    access_token: Option<String>,
}

#[derive(Debug, Clone)]
struct KiroRouteCandidateRow {
    account_name: String,
    profile_arn: Option<String>,
    user_id: Option<String>,
    status: String,
    max_concurrency: Option<i64>,
    rpm_limit: i64,
    min_start_interval_ms: Option<i64>,
    proxy_config_id: Option<String>,
    last_error: Option<String>,
    disabled: bool,
    minimum_remaining_credits_before_block: f64,
    manual_usage_limit: Option<f64>,
    auth_profile_arn: Option<String>,
    api_region: Option<String>,
    pool_strategy: String,
    proxy_mode: Option<String>,
    auth_proxy_config_id: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct AnthropicUpstreamChannelRow {
    channel_name: String,
    status: String,
    base_url: String,
    api_key: Option<String>,
    weight: i64,
    max_concurrency: i64,
    #[serde(default = "default_anthropic_upstream_rpm_limit_i64")]
    rpm_limit: i64,
    min_start_interval_ms: i64,
    #[serde(default)]
    cache_hit_rate_limits: Vec<llm_access_core::store::AnthropicCacheHitRateLimit>,
    proxy_mode: String,
    proxy_config_id: Option<String>,
    last_error: Option<String>,
    model_ids: Vec<String>,
    last_models_status: Option<String>,
    last_models_latency_ms: Option<i64>,
    last_models_checked_at_ms: Option<i64>,
    last_models_error: Option<String>,
    last_test_model: Option<String>,
    last_test_status: Option<String>,
    last_test_latency_ms: Option<i64>,
    last_test_at_ms: Option<i64>,
    last_test_error: Option<String>,
    created_at_ms: i64,
    updated_at_ms: i64,
    input_uncached_tokens: i64,
    input_cached_tokens: i64,
    output_tokens: i64,
    billable_tokens: i64,
    usage_missing_events: i64,
    last_used_at_ms: Option<i64>,
}

const fn default_anthropic_upstream_rpm_limit_i64() -> i64 {
    llm_access_core::store::DEFAULT_ANTHROPIC_UPSTREAM_RPM_LIMIT as i64
}

fn normalize_manual_usage_limit(value: f64) -> Option<f64> {
    value.is_finite().then(|| value.max(0.0))
}

fn aggregate_usage_rollup_deltas(
    events: &[UsageEvent],
) -> anyhow::Result<Vec<KeyUsageRollupDelta>> {
    let mut deltas = BTreeMap::<String, KeyUsageRollupDelta>::new();
    for event in events {
        if event.key_id.is_empty() {
            continue;
        }
        let delta = KeyUsageRollupDelta::from_usage_event(event)
            .context("aggregate postgres usage rollup delta")?;
        deltas
            .entry(delta.key_id.clone())
            .and_modify(|current| current.add_assign(&delta))
            .or_insert(delta);
    }
    Ok(deltas.into_values().collect())
}

#[derive(Clone)]
struct SqlxClient {
    pool: PgPool,
}

impl SqlxClient {
    async fn connect(database_url: &str) -> anyhow::Result<Self> {
        let max_connections = env::var("LLM_ACCESS_CONTROL_PG_MAX_CONNECTIONS")
            .ok()
            .and_then(|value| value.parse::<u32>().ok())
            .map(|value| value.clamp(1, 32))
            .unwrap_or(4);
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .min_connections(0)
            .acquire_timeout(Duration::from_secs(10))
            .idle_timeout(Duration::from_secs(60))
            .max_lifetime(Duration::from_secs(30 * 60))
            .connect(database_url)
            .await
            .context("connect sqlx postgres control repository")?;
        Ok(Self {
            pool,
        })
    }

    fn is_closed(&self) -> bool {
        self.pool.is_closed()
    }

    async fn query_opt(
        &self,
        sql: &str,
        params: &[&(dyn SqlxBindParam + Sync)],
    ) -> anyhow::Result<Option<PgRow>> {
        let args = build_pg_arguments(params)?;
        Ok(query_with(AssertSqlSafe(sql.to_owned()), args)
            .fetch_optional(&self.pool)
            .await
            .context("query optional sqlx postgres row")?
            .map(PgRow))
    }

    async fn query_one(
        &self,
        sql: &str,
        params: &[&(dyn SqlxBindParam + Sync)],
    ) -> anyhow::Result<PgRow> {
        let args = build_pg_arguments(params)?;
        let row = query_with(AssertSqlSafe(sql.to_owned()), args)
            .fetch_one(&self.pool)
            .await
            .context("query one sqlx postgres row")?;
        Ok(PgRow(row))
    }

    async fn query(
        &self,
        sql: &str,
        params: &[&(dyn SqlxBindParam + Sync)],
    ) -> anyhow::Result<Vec<PgRow>> {
        let args = build_pg_arguments(params)?;
        let rows = query_with(AssertSqlSafe(sql.to_owned()), args)
            .fetch_all(&self.pool)
            .await
            .context("query many sqlx postgres rows")?;
        Ok(rows.into_iter().map(PgRow).collect())
    }

    async fn execute(
        &self,
        sql: &str,
        params: &[&(dyn SqlxBindParam + Sync)],
    ) -> anyhow::Result<u64> {
        let args = build_pg_arguments(params)?;
        let result = query_with(AssertSqlSafe(sql.to_owned()), args)
            .execute(&self.pool)
            .await
            .context("execute sqlx postgres statement")?;
        Ok(result.rows_affected())
    }

    #[cfg(test)]
    async fn batch_execute(&self, sql: &str) -> anyhow::Result<()> {
        sqlx_core::raw_sql::raw_sql(AssertSqlSafe(sql.to_owned()))
            .execute(&self.pool)
            .await
            .context("execute raw sqlx postgres statement")?;
        Ok(())
    }

    async fn transaction(&self) -> anyhow::Result<SqlxTransaction<'_>> {
        let tx = self
            .pool
            .begin()
            .await
            .context("begin sqlx postgres transaction")?;
        Ok(SqlxTransaction {
            inner: Mutex::new(Some(tx)),
        })
    }

    #[cfg(test)]
    async fn close(&self) {
        self.pool.close().await;
    }
}

struct SqlxTransaction<'a> {
    inner: Mutex<Option<sqlx_postgres::PgTransaction<'a>>>,
}

impl<'a> SqlxTransaction<'a> {
    async fn query_opt(
        &self,
        sql: &str,
        params: &[&(dyn SqlxBindParam + Sync)],
    ) -> anyhow::Result<Option<PgRow>> {
        let args = build_pg_arguments(params)?;
        let mut guard = self.inner.lock().await;
        let tx = guard
            .as_mut()
            .context("sqlx postgres transaction is already finished")?;
        Ok(query_with(AssertSqlSafe(sql.to_owned()), args)
            .fetch_optional(&mut **tx)
            .await
            .context("query optional sqlx postgres transaction row")?
            .map(PgRow))
    }

    async fn execute(
        &self,
        sql: &str,
        params: &[&(dyn SqlxBindParam + Sync)],
    ) -> anyhow::Result<u64> {
        let args = build_pg_arguments(params)?;
        let mut guard = self.inner.lock().await;
        let tx = guard
            .as_mut()
            .context("sqlx postgres transaction is already finished")?;
        let result = query_with(AssertSqlSafe(sql.to_owned()), args)
            .execute(&mut **tx)
            .await
            .context("execute sqlx postgres transaction statement")?;
        Ok(result.rows_affected())
    }

    async fn commit(self) -> anyhow::Result<()> {
        let mut guard = self.inner.lock().await;
        let tx = guard
            .take()
            .context("sqlx postgres transaction is already finished")?;
        drop(guard);
        tx.commit()
            .await
            .context("commit sqlx postgres transaction")?;
        Ok(())
    }
}

/// Async Postgres-backed control-plane repository.
pub struct PostgresControlRepository {
    client: SqlxClient,
    codex_status_cache: Arc<RwLock<Option<CachedCodexRateLimitStatus>>>,
    request_cache: Option<RequestCache>,
    local_dispatch: OnceLock<Arc<crate::local_dispatch_cache::LocalDispatchCache>>,
    rebuilds: RequestCacheRebuilds,
    proxy_scope: ProxyConfigScope,
    managed_account_scope: llm_access_core::store::AccountScope,
}

/// Legacy error string. The API no longer waits for a full hydrate.
pub const DISPATCH_CACHE_NOT_READY: &str = "dispatch_cache_not_ready";

/// In-process singleflight maps keyed by generation so a dispatch bump only
/// rebuilds each snapshot/view once. Waiters that time out do not take over;
/// callers use the SQL ≤10 fallback instead.
struct RequestCacheRebuilds {
    kiro_snapshots: cache_coalesce::Singleflight<
        cache_coalesce::CachedSnapshotFill<crate::request_cache::CachedKiroRequestSnapshot>,
    >,
    kiro_account_views: cache_coalesce::Singleflight<
        cache_coalesce::CachedAccountViewFill<crate::request_cache::CachedKiroAccountView>,
    >,
    codex_snapshots: cache_coalesce::Singleflight<
        cache_coalesce::CachedSnapshotFill<crate::request_cache::CachedCodexRequestSnapshot>,
    >,
    codex_account_views: cache_coalesce::Singleflight<
        cache_coalesce::CachedAccountViewFill<crate::request_cache::CachedCodexAccountView>,
    >,
}

impl RequestCacheRebuilds {
    fn new() -> Self {
        Self {
            kiro_snapshots: cache_coalesce::Singleflight::new(),
            kiro_account_views: cache_coalesce::Singleflight::new(),
            codex_snapshots: cache_coalesce::Singleflight::new(),
            codex_account_views: cache_coalesce::Singleflight::new(),
        }
    }
}

/// Proxy attribution resolved for one consumed usage event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageProxyAttribution {
    /// Provider type that owns the account.
    pub provider_type: String,
    /// Account name used by the upstream request.
    pub account_name: String,
    /// Effective proxy source (`fixed`, `binding`, `none`, ...).
    pub proxy_source: String,
    /// Effective proxy config id when known.
    pub proxy_config_id: Option<String>,
    /// Effective proxy config name when known.
    pub proxy_config_name: Option<String>,
    /// Effective proxy URL when known.
    pub proxy_url: Option<String>,
}

#[derive(Debug, Clone)]
struct CachedCodexRateLimitStatus {
    snapshot: CodexRateLimitStatus,
    loaded_at: Instant,
}

type KiroCachedStatusParts = (Option<AdminKiroBalanceView>, AdminKiroCacheView);

struct KiroAdminAccountViewContext {
    default_cache: AdminKiroCacheView,
    status_by_account: BTreeMap<String, KiroCachedStatusParts>,
    proxy_configs_by_id: BTreeMap<String, AdminProxyConfig>,
    kiro_proxy_binding: AdminProxyBinding,
}

struct CodexAdminAccountViewContext {
    proxy_configs_by_id: BTreeMap<String, AdminProxyConfig>,
    codex_proxy_binding: AdminProxyBinding,
}

struct ProviderProxyResolutionContext {
    proxy_configs_by_id: BTreeMap<String, AdminProxyConfig>,
    binding: AdminProxyBinding,
}

/// Node-local scope used to resolve effective proxy slot contents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyConfigScope {
    node_id: String,
    is_core: bool,
}

impl ProxyConfigScope {
    /// Default core scope used when cluster identity is not configured.
    pub fn core() -> Self {
        Self {
            node_id: "core".to_string(),
            is_core: true,
        }
    }

    /// Non-core node scope keyed by the configured node id.
    pub fn node(node_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            is_core: false,
        }
    }

    fn cache_key_segment(&self) -> &str {
        &self.node_id
    }

    fn scope_node_id(&self) -> Option<String> {
        Some(self.node_id.clone())
    }

    fn can_edit_slot_metadata(&self) -> bool {
        self.is_core
    }
}

#[derive(Debug, Clone)]
struct ProxyConfigNodeOverride {
    proxy_url: String,
    proxy_username: Option<String>,
    proxy_password: Option<String>,
    status: String,
    created_at_ms: i64,
    updated_at_ms: i64,
}

#[derive(Debug, Clone)]
struct ProxyEndpointCheckRow {
    proxy_config_id: String,
    provider_type: String,
    check: AdminProxyEndpointCheck,
}

#[derive(Debug, Clone)]
struct CodexAdminAccountListRow {
    id_token: Option<String>,
    account_name: String,
    installation_id: String,
    account_id: Option<String>,
    email: Option<String>,
    status: String,
    map_gpt53_codex_to_spark: bool,
    auth_refresh_enabled: bool,
    route_weight_tier: Option<String>,
    proxy_mode: String,
    proxy_config_id: Option<String>,
    request_max_concurrency: Option<i64>,
    request_min_start_interval_ms: Option<i64>,
    request_rpm_limit: i64,
    codex_fast_enabled: bool,
    codex_image_generation_enabled: bool,
    codex_image_generation_max_concurrency: i64,
    last_refresh_at_ms: Option<i64>,
    last_error: Option<String>,
    access_token: Option<String>,
    plan_type: Option<String>,
    primary_remaining_percent: Option<f64>,
    secondary_remaining_percent: Option<f64>,
    last_usage_checked_at_ms: Option<i64>,
    last_usage_success_at_ms: Option<i64>,
    usage_error_message: Option<String>,
    auto_reset_rate_limit_enabled: bool,
    auto_reset_rate_limit_threshold_percent: i64,
    default_environment: Option<llm_access_core::store::CodexDefaultEnvironment>,
    session_capacity: llm_access_core::store::CodexSessionCapacityConfig,
}

#[derive(Debug, Clone)]
struct KiroAdminAccountListRow {
    account_name: String,
    auth_method: String,
    profile_arn: Option<String>,
    user_id: Option<String>,
    status: String,
    provider: Option<String>,
    email: Option<String>,
    expires_at: Option<String>,
    auth_profile_arn: Option<String>,
    has_refresh_token: bool,
    disabled_json: bool,
    disabled_reason: Option<String>,
    source: Option<String>,
    source_db_path: Option<String>,
    last_imported_at: Option<i64>,
    subscription_title: Option<String>,
    region: Option<String>,
    auth_region: Option<String>,
    api_region: Option<String>,
    machine_id: Option<String>,
    max_concurrency: Option<i64>,
    rpm_limit: i64,
    auth_max_concurrency: Option<i64>,
    min_start_interval_ms: Option<i64>,
    auth_min_start_interval_ms: Option<i64>,
    minimum_remaining_credits_before_block: Option<f64>,
    manual_usage_limit: Option<f64>,
    pool_strategy: String,
    proxy_mode: Option<String>,
    proxy_config_id: Option<String>,
    auth_proxy_config_id: Option<String>,
    proxy_url: Option<String>,
    last_error: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(default)]
struct CodexAccountSettings {
    map_gpt53_codex_to_spark: bool,
    auth_refresh_enabled: bool,
    default_environment: Option<llm_access_core::store::CodexDefaultEnvironment>,
    session_capacity: llm_access_core::store::CodexSessionCapacityConfig,
    auto_reset_rate_limit_enabled: bool,
    auto_reset_rate_limit_threshold_percent: u64,
    route_weight_tier: Option<String>,
    proxy_mode: String,
    proxy_config_id: Option<String>,
    request_max_concurrency: Option<u64>,
    request_min_start_interval_ms: Option<u64>,
    request_rpm_limit: u64,
    codex_fast_enabled: bool,
    codex_image_generation_enabled: bool,
    codex_image_generation_max_concurrency: u64,
}

impl Default for CodexAccountSettings {
    fn default() -> Self {
        Self {
            map_gpt53_codex_to_spark: false,
            auth_refresh_enabled: true,
            default_environment: None,
            session_capacity: Default::default(),
            auto_reset_rate_limit_enabled: false,
            auto_reset_rate_limit_threshold_percent:
                llm_access_core::store::DEFAULT_CODEX_AUTO_RESET_RATE_LIMIT_THRESHOLD_PERCENT,
            route_weight_tier: None,
            proxy_mode: "inherit".to_string(),
            proxy_config_id: None,
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            request_rpm_limit: llm_access_core::store::DEFAULT_CODEX_ACCOUNT_RPM_LIMIT,
            codex_fast_enabled: false,
            codex_image_generation_enabled: false,
            codex_image_generation_max_concurrency:
                llm_access_core::store::DEFAULT_CODEX_IMAGE_GENERATION_MAX_CONCURRENCY,
        }
    }
}

impl PostgresControlRepository {
    /// Restrict managed-account reads, writes and route resolution in this
    /// repository.
    pub fn with_managed_account_scope(
        mut self,
        scope: llm_access_core::store::AccountScope,
    ) -> Self {
        self.managed_account_scope = scope;
        self
    }
    fn managed_account_providers(&self) -> String {
        self.managed_account_scope
            .allowed_upstreams()
            .iter()
            .map(|provider| provider.as_storage_str())
            .collect::<Vec<_>>()
            .join(",")
    }

    /// Connect to the Postgres control plane and run pending migrations.
    pub async fn connect(
        database_url: &str,
        request_cache_config: Option<RequestCacheConfig>,
    ) -> anyhow::Result<Self> {
        Self::connect_with_proxy_scope(database_url, request_cache_config, ProxyConfigScope::core())
            .await
    }

    /// Connect to the Postgres control plane with an explicit proxy resolution
    /// scope.
    pub async fn connect_with_proxy_scope(
        database_url: &str,
        request_cache_config: Option<RequestCacheConfig>,
        proxy_scope: ProxyConfigScope,
    ) -> anyhow::Result<Self> {
        let client = SqlxClient::connect(database_url).await?;
        llm_access_migrations::run_postgres_migrations(&client.pool).await?;
        Self::from_sqlx_client(client, request_cache_config, proxy_scope)
    }

    /// Connect to the Postgres control plane without running migrations.
    pub async fn connect_without_migrations(
        database_url: &str,
        request_cache_config: Option<RequestCacheConfig>,
    ) -> anyhow::Result<Self> {
        let client = SqlxClient::connect(database_url).await?;
        Self::from_sqlx_client(client, request_cache_config, ProxyConfigScope::core())
    }

    /// Backward-compatible alias for callers that only need read paths.
    pub async fn connect_read_only(
        database_url: &str,
        request_cache_config: Option<RequestCacheConfig>,
    ) -> anyhow::Result<Self> {
        Self::connect_without_migrations(database_url, request_cache_config).await
    }

    /// Verify the provider-neutral managed-account schema.
    pub async fn verify_managed_account_schema(&self) -> anyhow::Result<()> {
        self.ensure_connection_alive()?;
        let row = self
            .client
            .query_one(
                "SELECT COUNT(*) = 19 AS accounts_exist
                 FROM information_schema.columns
                 WHERE table_schema = 'public'
                   AND table_name = 'llm_managed_accounts'
                   AND column_name IN (
                       'account_id', 'upstream_provider', 'label', 'email', 'user_id',
                       'status', 'source', 'auth_json', 'request_max_concurrency',
                       'request_min_start_interval_ms', 'request_rpm_limit', 'proxy_mode',
                       'proxy_config_id', 'last_error', 'upstream_snapshot_json',
                       'upstream_snapshot_at_ms', 'upstream_snapshot_error',
                       'created_at_ms', 'updated_at_ms'
                   )",
                &[],
            )
            .await
            .context("inspect managed-account schema")?;
        let accounts_exist: bool = row.get("accounts_exist");
        if accounts_exist {
            return Ok(());
        }
        anyhow::bail!(
            "Managed account policy schema is missing; apply llm-access postgres migration 91 \
             (llm_managed_accounts)"
        )
    }

    /// Verify that Codex image gateway columns have already been migrated.
    pub async fn verify_codex_image_gateway_schema(&self) -> anyhow::Result<()> {
        let row = self
            .client
            .query_one(
                "SELECT
                    (
                        SELECT COUNT(*) = 2
                        FROM information_schema.columns
                        WHERE table_schema = 'public'
                          AND table_name = 'llm_key_route_config'
                          AND column_name IN (
                              'codex_image_generation_enabled',
                              'codex_image_direct_generation_enabled'
                          )
                    ) AS route_toggle_exists,
                    (
                        SELECT COUNT(*) = 3
                        FROM information_schema.columns
                        WHERE table_schema = 'public'
                          AND table_name = 'llm_key_usage_rollups'
                          AND column_name IN (
                              'codex_image_usage_tokens',
                              'codex_image_usage_missing_events',
                              'codex_image_last_used_at_ms'
                          )
                    ) AS usage_rollup_exists",
                &[],
            )
            .await
            .context("inspect codex image gateway schema")?;
        let route_toggle_exists: bool = row.get("route_toggle_exists");
        let usage_rollup_exists: bool = row.get("usage_rollup_exists");
        anyhow::ensure!(
            route_toggle_exists && usage_rollup_exists,
            "missing codex image gateway schema columns; run llm-access Postgres migrations 0030 \
             through 0032 before starting llm-access-codex-image"
        );
        Ok(())
    }

    fn from_sqlx_client(
        client: SqlxClient,
        request_cache_config: Option<RequestCacheConfig>,
        proxy_scope: ProxyConfigScope,
    ) -> anyhow::Result<Self> {
        let request_cache = request_cache_config.map(RequestCache::new).transpose()?;
        Ok(Self {
            client,
            codex_status_cache: Arc::new(RwLock::new(None)),
            request_cache,
            local_dispatch: OnceLock::new(),
            rebuilds: RequestCacheRebuilds::new(),
            proxy_scope,
            managed_account_scope: llm_access_core::store::AccountScope::All,
        })
    }

    async fn connect_fresh_client(&self) -> anyhow::Result<SqlxClient> {
        Ok(self.client.clone())
    }

    /// Attach the always-on in-process replica. `connect*` never attaches this.
    pub fn attach_local_dispatch(
        &self,
        cache: Arc<crate::local_dispatch_cache::LocalDispatchCache>,
    ) {
        let _ = self.local_dispatch.set(cache);
    }

    /// Return the attached replica when the API constructed one.
    pub(crate) fn local_dispatch(
        &self,
    ) -> Option<&Arc<crate::local_dispatch_cache::LocalDispatchCache>> {
        self.local_dispatch.get()
    }


    async fn invalidate_proxy_metadata_cache(&self) {
        let Some(cache) = self.request_cache.as_ref() else {
            return;
        };
        let scope = self.proxy_scope.cache_key_segment();
        let configs_key = cache.proxy_configs_key(scope);
        let codex_binding_key = cache.proxy_binding_key(core_store::PROVIDER_CODEX, scope);
        let kiro_binding_key = cache.proxy_binding_key(core_store::PROVIDER_KIRO, scope);
        if let Err(err) = cache
            .delete_many([
                configs_key.as_str(),
                codex_binding_key.as_str(),
                kiro_binding_key.as_str(),
            ])
            .await
        {
            tracing::warn!(error = %err, "failed to invalidate proxy metadata cache");
        }
    }

    async fn current_proxy_metadata_generation(&self) -> i64 {
        let codex = self
            .current_dispatch_generation(core_store::PROVIDER_CODEX)
            .await;
        let kiro = self
            .current_dispatch_generation(core_store::PROVIDER_KIRO)
            .await;
        codex.max(kiro)
    }

    fn ensure_connection_alive(&self) -> anyhow::Result<()> {
        if self.client.is_closed() {
            anyhow::bail!("sqlx postgres control pool is closed");
        }
        Ok(())
    }

    async fn current_dispatch_generation(&self, provider: &str) -> i64 {
        match self.current_dispatch_generation_checked(provider).await {
            Ok(value) => value,
            Err(err) => {
                let key = self
                    .request_cache
                    .as_ref()
                    .map(|cache| cache.dispatch_generation_key(provider))
                    .unwrap_or_default();
                tracing::warn!(
                    provider,
                    key = %key,
                    error = %err,
                    "request cache generation read failed; falling back to generation=0"
                );
                0
            },
        }
    }

    async fn current_dispatch_generation_checked(&self, provider: &str) -> anyhow::Result<i64> {
        let Some(cache) = self.request_cache.as_ref() else {
            return Ok(0);
        };
        let key = cache.dispatch_generation_key(provider);
        match cache.get_i64(&key).await {
            Ok(Some(value)) => Ok(value),
            Ok(None) => Ok(0),
            Err(err) => Err(err),
        }
    }

    async fn bump_dispatch_generation(&self, provider: &str) {
        if let Some(cache) = self.request_cache.as_ref() {
            let key = cache.dispatch_generation_key(provider);
            if let Err(err) = cache.incr(&key).await {
                tracing::warn!(
                    provider,
                    key = %key,
                    error = %err,
                    "request cache generation bump failed"
                );
            }
        }
        self.notify_local_hydrate();
    }

    async fn count_rows(
        &self,
        count_all_sql: &str,
        count_status_sql: &str,
        status: Option<&str>,
    ) -> anyhow::Result<usize> {
        self.ensure_connection_alive()?;
        let count: i64 = if let Some(status) = status {
            self.client
                .query_one(count_status_sql, &[&status])
                .await
                .context("count filtered rows")?
                .get(0)
        } else {
            self.client
                .query_one(count_all_sql, &[])
                .await
                .context("count rows")?
                .get(0)
        };
        Ok(count.max(0) as usize)
    }
}

fn hash_bearer_secret(secret: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(secret.as_bytes());
    format!("{:x}", hasher.finalize())
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

#[async_trait]
impl ControlStore for PostgresControlRepository {
    async fn resolve_codex_identity_aliases(
        &self,
        proposed: &[core_store::CodexIdentityAlias],
    ) -> anyhow::Result<Vec<core_store::CodexIdentityAlias>> {
        anyhow::ensure!(proposed.len() <= 4096, "too many Codex identity aliases");
        if proposed.is_empty() {
            return Ok(Vec::new());
        }
        let payload = serde_json::to_value(proposed)?;
        let client = self.connect_fresh_client().await?;
        // Sort inserts to avoid lock-order inversions between overlapping
        // batches. A separate SELECT sees concurrent conflict winners after
        // INSERT waits for them; a single CTE would use an older MVCC snapshot.
        client
            .execute(
                "INSERT INTO llm_codex_identity_aliases (fingerprint, id)
             SELECT fingerprint, id::uuid FROM jsonb_to_recordset($1::jsonb)
             AS proposed(fingerprint TEXT, id TEXT) ORDER BY fingerprint
             ON CONFLICT (fingerprint) DO NOTHING",
                &[&payload],
            )
            .await?;
        Ok(client
            .query(
                "SELECT aliases.fingerprint, aliases.id::text AS id
             FROM llm_codex_identity_aliases aliases
             JOIN jsonb_to_recordset($1::jsonb) AS proposed(fingerprint TEXT)
             USING (fingerprint) ORDER BY aliases.fingerprint",
                &[&payload],
            )
            .await?
            .into_iter()
            .map(|row| core_store::CodexIdentityAlias {
                fingerprint: row.get("fingerprint"),
                id: row.get("id"),
            })
            .collect())
    }

    async fn load_codex_session_snapshots(
        &self,
    ) -> anyhow::Result<Vec<core_store::CodexSessionSnapshot>> {
        let client = self.connect_fresh_client().await?;
        Ok(client
            .query(
                "SELECT kind, account_identity, state_json, updated_at_ms FROM \
                 llm_codex_session_snapshots",
                &[],
            )
            .await?
            .into_iter()
            .map(|row| core_store::CodexSessionSnapshot {
                kind: if row.get::<_, &str>("kind") == "identity_cache" {
                    core_store::CodexSessionSnapshotKind::IdentityCache
                } else {
                    core_store::CodexSessionSnapshotKind::Account
                },
                account_identity: row.get("account_identity"),
                state: row.get("state_json"),
                updated_at_ms: row.get("updated_at_ms"),
            })
            .collect())
    }

    async fn save_codex_session_snapshots(
        &self,
        snapshots: &[core_store::CodexSessionSnapshot],
    ) -> anyhow::Result<()> {
        let client = self.connect_fresh_client().await?;
        let tx = client.transaction().await?;
        // One live API owns this process-local pool. Replace the retained set
        // atomically, including deleted/expired identities, with two statements.
        tx.execute("DELETE FROM llm_codex_session_snapshots", &[])
            .await?;
        let payload = serde_json::to_value(snapshots)?;
        tx.execute(
            "INSERT INTO llm_codex_session_snapshots (kind, account_identity, state_json, \
             updated_at_ms)
            SELECT kind, account_identity, state, updated_at_ms FROM jsonb_to_recordset($1::jsonb)
            AS rows(kind TEXT, account_identity TEXT, state JSONB, updated_at_ms BIGINT)",
            &[&payload],
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn authenticate_bearer_secret(
        &self,
        secret: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        let hash = hash_bearer_secret(secret);
        if let Some(cache) = self.local_dispatch() {
            let lookup_started = Instant::now();
            if let Some(key) = cache.authenticate(&hash) {
                cache.note_auth(
                    true,
                    lookup_started.elapsed().as_micros().min(u64::MAX as u128) as u64,
                );
                return Ok(Some(key));
            }
            let lookup_us = lookup_started.elapsed().as_micros().min(u64::MAX as u128) as u64;
            cache.note_auth(false, lookup_us);
            self.lazy_fill_dispatch_key(cache, &hash, lookup_us).await?;
            if let Some(key) = cache.authenticate(&hash) {
                return Ok(Some(key));
            }
            return Ok(None);
        }
        self.load_authenticated_key_cached(&hash).await
    }

    async fn apply_usage_rollup(&self, event: &UsageEvent) -> anyhow::Result<()> {
        self.apply_usage_rollups_batch(std::slice::from_ref(event))
            .await
    }

    async fn record_codex_image_key_usage(
        &self,
        key_id: &str,
        usage_tokens: Option<u64>,
        used_at_ms: i64,
    ) -> anyhow::Result<()> {
        PostgresControlRepository::record_codex_image_key_usage(
            self,
            key_id,
            usage_tokens,
            used_at_ms,
        )
        .await
    }

    async fn record_anthropic_upstream_channel_usage(
        &self,
        channel_name: &str,
        delta: AnthropicUpstreamChannelUsageDelta,
    ) -> anyhow::Result<()> {
        PostgresControlRepository::record_anthropic_upstream_channel_usage(
            self,
            channel_name,
            delta,
        )
        .await
    }

    async fn record_anthropic_upstream_channel_error(
        &self,
        channel_name: &str,
        error: &str,
        occurred_at_ms: i64,
    ) -> anyhow::Result<()> {
        PostgresControlRepository::record_anthropic_upstream_channel_error(
            self,
            channel_name,
            error,
            occurred_at_ms,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    mod antigravity_control_tests;
    mod astra_pricing_tests;
    mod codex_snapshot_tests;
    mod key_compaction_tests;
    mod key_fallback_tests;
    mod key_fast_mode_tests;
    mod key_image_pruning_tests;
    mod key_low_load_tests;
    mod kiro_credit_usage_tests;
    mod model_catalog_tests;
    mod opencode_control_tests;
    mod protocol_alignment_tests;
    mod rpm_exemption_tests;
    mod session_capacity_tests;
    use std::{collections::HashSet, sync::OnceLock};

    use anyhow::Context;
    use llm_access_core::{
        provider::{ProtocolFamily, ProviderType, RouteStrategy},
        store::{
            AccountModelUsageRollupDelta, AdminAccountUsageStore,
            AdminAnthropicUpstreamChannelPatch, AdminAnthropicUpstreamModelsStatusUpdate,
            AdminAnthropicUpstreamStore, AdminAnthropicUpstreamTestStatusUpdate,
            AdminCodexAccountPageQuery, AdminCodexAccountSortMode, AdminCodexAccountStore,
            AdminConfigStore, AdminKeyStore, AdminKiroAccountStore,
            AdminModerationBannedSessionPageQuery, AdminModerationKeywordPageQuery,
            AdminModerationStore, AdminPageRequest, AdminProxyConfigPatch, AdminProxyStore,
            AdminProxyTrafficSnapshot, AdminReviewQueueStore, AnthropicCacheHitRateLimit,
            AnthropicUpstreamChannelUsageDelta, CodexResetCreditAttemptState,
            CodexResetCreditClaimOutcome, CodexResetCreditClaimRequest,
            CodexResetCreditFinishOutcome, CodexResetCreditFinishRequest, CodexResetCreditStore,
            ControlStore, KeyUsageRollupDelta, NewAdminAnthropicUpstreamChannel,
            NewAdminProxyConfig, NewModerationAllowlistKeyword, NewModerationBannedSession,
            NewModerationCategory, NewModerationKeyword, NewPublicAccountContributionRequest,
            ProviderRouteStore, ProxyTrafficTotals, PublicSubmissionStore, PublicUsageStore,
            UsageEventSink, UsageRollupBatch, UsageRollupBatchSink,
            MODERATION_SESSION_STATUS_UNBANNED,
        },
    };
    use serde::Serialize;
    use sha2::{Digest, Sha256};

    use super::{CodexAccountSettings, SqlxClient};

    static TEST_DB_LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    static TEST_DB_INITIALIZED: OnceLock<tokio::sync::Mutex<HashSet<String>>> = OnceLock::new();

    #[test]
    fn legacy_codex_account_settings_default_auto_reset_to_disabled_at_three_percent() {
        let settings: CodexAccountSettings =
            serde_json::from_str(r#"{"auth_refresh_enabled":true}"#)
                .expect("decode legacy Codex account settings");

        assert!(!settings.auto_reset_rate_limit_enabled);
        assert_eq!(
            settings.auto_reset_rate_limit_threshold_percent,
            llm_access_core::store::DEFAULT_CODEX_AUTO_RESET_RATE_LIMIT_THRESHOLD_PERCENT
        );
    }

    pub(super) async fn test_db_guard() -> tokio::sync::MutexGuard<'static, ()> {
        TEST_DB_LOCK
            .get_or_init(|| tokio::sync::Mutex::new(()))
            .lock()
            .await
    }

    fn test_db_initialization_key(database_url: &str) -> String {
        format!("{:x}", Sha256::digest(database_url.as_bytes()))
    }

    fn mark_test_db_needs_initialization(
        initialized: &mut HashSet<String>,
        database_url: &str,
    ) -> bool {
        initialized.insert(test_db_initialization_key(database_url))
    }

    pub(super) async fn ensure_test_db_schema(database_url: &str) -> anyhow::Result<()> {
        let initialized =
            TEST_DB_INITIALIZED.get_or_init(|| tokio::sync::Mutex::new(HashSet::new()));
        let mut initialized = initialized.lock().await;
        if !mark_test_db_needs_initialization(&mut initialized, database_url) {
            return Ok(());
        }

        if let Err(error) = crate::initialize_postgres_target(database_url)
            .await
            .context("initialize postgres test database")
        {
            initialized.remove(&test_db_initialization_key(database_url));
            return Err(error);
        }

        Ok(())
    }

    async fn reset_test_db(database_url: &str) -> anyhow::Result<()> {
        ensure_test_db_schema(database_url).await?;
        let client = SqlxClient::connect(database_url)
            .await
            .context("connect postgres test database")?;
        client
            .batch_execute(
                "TRUNCATE TABLE
                    llm_codex_identity_aliases,
                    llm_codex_session_snapshots,
                    llm_codex_reset_credit_attempts,
                    llm_moderation_banned_sessions,
                    llm_moderation_allowlist_keywords,
                    llm_moderation_keywords,
                    llm_moderation_categories,
                    llm_account_import_job_items,
                    llm_account_import_jobs,
                    llm_codex_status_cache,
                    llm_sponsor_requests,
                    gpt2api_account_contribution_requests,
                    llm_account_contribution_requests,
                    llm_token_requests,
                    llm_kiro_status_cache,
                    llm_kiro_accounts,
                    llm_codex_accounts,
                    llm_anthropic_upstream_channel_usage_rollups,
                    llm_anthropic_upstream_channels,
                    llm_proxy_config_endpoint_checks,
                    llm_proxy_config_node_overrides,
                    llm_proxy_bindings,
                    llm_proxy_configs,
                    llm_account_groups,
                    llm_runtime_config,
                    llm_upstream_model_catalogs,
                    llm_usage_segment_events,
                    llm_usage_segment_key_rollups,
                    llm_usage_segments,
                    llm_account_model_usage_rollups,
                    llm_key_usage_rollup_applied_batches,
                    llm_key_usage_rollups,
                    llm_key_route_config,
                    llm_keys CASCADE",
            )
            .await
            .context("truncate postgres test fixtures")?;
        client.close().await;
        Ok(())
    }

    #[test]
    fn test_db_initialization_marker_runs_once_per_database_url() {
        let mut initialized = HashSet::new();

        assert!(mark_test_db_needs_initialization(
            &mut initialized,
            "postgres://user:secret@localhost/one"
        ));
        assert!(!mark_test_db_needs_initialization(
            &mut initialized,
            "postgres://user:secret@localhost/one"
        ));
        assert!(mark_test_db_needs_initialization(
            &mut initialized,
            "postgres://user:secret@localhost/two"
        ));
    }

    fn reset_credit_claim_request(
        idempotency_key: &str,
        credit_id: Option<&str>,
        lease_duration_ms: i64,
    ) -> CodexResetCreditClaimRequest {
        CodexResetCreditClaimRequest {
            idempotency_key: idempotency_key.to_string(),
            account_name: "codex-primary".to_string(),
            account_id: Some("account-1".to_string()),
            credit_id: credit_id.map(str::to_string),
            actor_fingerprint: "sha256:actor".to_string(),
            client_ip: Some("127.0.0.1".to_string()),
            request_id: Some(format!("request-{idempotency_key}")),
            trace_id: Some("trace-1".to_string()),
            lease_duration_ms,
        }
    }

    fn completed_reset_credit_finish(
        idempotency_key: &str,
        claim_token: String,
    ) -> CodexResetCreditFinishRequest {
        CodexResetCreditFinishRequest {
            idempotency_key: idempotency_key.to_string(),
            claim_token,
            state: CodexResetCreditAttemptState::Completed,
            upstream_request_id: Some("upstream-request-1".to_string()),
            result_code: Some("success".to_string()),
            windows_reset: Some(2),
            sanitized_error: None,
        }
    }

    async fn expire_reset_credit_lease(
        database_url: &str,
        idempotency_key: &str,
    ) -> anyhow::Result<()> {
        let client = SqlxClient::connect(database_url)
            .await
            .context("connect postgres test database")?;
        client
            .execute(
                "UPDATE llm_codex_reset_credit_attempts
                 SET lease_expires_at_ms = 0
                 WHERE idempotency_key = $1",
                &[&idempotency_key],
            )
            .await
            .context("expire postgres reset-credit test lease")?;
        client.close().await;
        Ok(())
    }

    fn expect_claimed(outcome: CodexResetCreditClaimOutcome) -> (String, u64) {
        match outcome {
            CodexResetCreditClaimOutcome::Claimed {
                claim_token,
                upstream_attempt_count,
                ..
            } => (claim_token, upstream_attempt_count),
            other => panic!("expected claimed outcome, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn postgres_reset_credit_concurrent_duplicate_has_one_owner() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");
        let request = reset_credit_claim_request("concurrent-key", Some("credit-1"), 60_000);

        let (left, right) = tokio::join!(
            repo.claim_codex_reset_credit_attempt(request.clone()),
            repo.claim_codex_reset_credit_attempt(request)
        );
        let outcomes = [left.expect("left claim"), right.expect("right claim")];
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| matches!(outcome, CodexResetCreditClaimOutcome::Claimed { .. }))
                .count(),
            1
        );
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| matches!(outcome, CodexResetCreditClaimOutcome::Busy { .. }))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn postgres_reset_credit_terminal_result_replays_and_binding_conflicts() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");
        let request = reset_credit_claim_request("replay-key", Some("credit-1"), 60_000);
        let (claim_token, attempt_count) = expect_claimed(
            repo.claim_codex_reset_credit_attempt(request.clone())
                .await
                .expect("claim reset credit"),
        );
        assert_eq!(attempt_count, 1);

        let finished = repo
            .finish_codex_reset_credit_attempt(completed_reset_credit_finish(
                "replay-key",
                claim_token,
            ))
            .await
            .expect("finish reset credit");
        assert!(matches!(
            finished,
            CodexResetCreditFinishOutcome::Finished(ref result)
                if result.state == CodexResetCreditAttemptState::Completed
                    && result.result_code.as_deref() == Some("success")
                    && result.windows_reset == Some(2)
                    && result.upstream_request_id.as_deref() == Some("upstream-request-1")
        ));

        let replay = repo
            .claim_codex_reset_credit_attempt(request.clone())
            .await
            .expect("replay reset credit");
        assert!(matches!(
            replay,
            CodexResetCreditClaimOutcome::Replay(ref result)
                if result.state == CodexResetCreditAttemptState::Completed
                    && result.result_code.as_deref() == Some("success")
                    && result.windows_reset == Some(2)
                    && result.upstream_request_id.as_deref() == Some("upstream-request-1")
        ));

        let conflict = repo
            .claim_codex_reset_credit_attempt(CodexResetCreditClaimRequest {
                credit_id: Some("credit-2".to_string()),
                ..request
            })
            .await
            .expect("conflicting reset credit");
        assert_eq!(conflict, CodexResetCreditClaimOutcome::Conflict);
    }

    #[tokio::test]
    async fn postgres_reset_credit_busy_until_database_lease_expiry_and_old_owner_cas() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");
        let request = reset_credit_claim_request("takeover-key", Some("credit-1"), 60_000);
        let (old_token, attempt_count) = expect_claimed(
            repo.claim_codex_reset_credit_attempt(request.clone())
                .await
                .expect("initial claim"),
        );
        assert_eq!(attempt_count, 1);

        let busy = repo
            .claim_codex_reset_credit_attempt(request.clone())
            .await
            .expect("busy claim");
        assert!(matches!(busy, CodexResetCreditClaimOutcome::Busy {
            remaining_lease_ms,
            upstream_attempt_count: 1,
            ..
        } if remaining_lease_ms > 0 && remaining_lease_ms <= 60_000));

        expire_reset_credit_lease(&database_url, "takeover-key")
            .await
            .expect("expire reset-credit lease in database");

        let (new_token, attempt_count) = expect_claimed(
            repo.claim_codex_reset_credit_attempt(request)
                .await
                .expect("lease takeover"),
        );
        assert_ne!(new_token, old_token);
        assert_eq!(attempt_count, 2);

        let old_finish = repo
            .finish_codex_reset_credit_attempt(completed_reset_credit_finish(
                "takeover-key",
                old_token,
            ))
            .await
            .expect("old owner finish");
        assert_eq!(old_finish, CodexResetCreditFinishOutcome::LostClaim);

        let new_finish = repo
            .finish_codex_reset_credit_attempt(completed_reset_credit_finish(
                "takeover-key",
                new_token,
            ))
            .await
            .expect("new owner finish");
        assert!(matches!(new_finish, CodexResetCreditFinishOutcome::Finished(_)));
    }

    #[tokio::test]
    async fn postgres_reset_credit_retryable_reclaims_and_failed_replays() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");
        let request = reset_credit_claim_request("retryable-key", None, 60_000);
        let (first_token, _) = expect_claimed(
            repo.claim_codex_reset_credit_attempt(request.clone())
                .await
                .expect("initial claim"),
        );
        let retryable = repo
            .finish_codex_reset_credit_attempt(CodexResetCreditFinishRequest {
                idempotency_key: "retryable-key".to_string(),
                claim_token: first_token.clone(),
                state: CodexResetCreditAttemptState::Retryable,
                upstream_request_id: Some("upstream-retry".to_string()),
                result_code: None,
                windows_reset: None,
                sanitized_error: Some("upstream timeout".to_string()),
            })
            .await
            .expect("release retryable claim");
        assert!(matches!(
            retryable,
            CodexResetCreditFinishOutcome::Finished(ref result)
                if result.state == CodexResetCreditAttemptState::Retryable
        ));

        let (second_token, attempt_count) = expect_claimed(
            repo.claim_codex_reset_credit_attempt(request)
                .await
                .expect("retryable reclaim"),
        );
        assert_ne!(second_token, first_token);
        assert_eq!(attempt_count, 2);

        let failed = repo
            .finish_codex_reset_credit_attempt(CodexResetCreditFinishRequest {
                idempotency_key: "retryable-key".to_string(),
                claim_token: second_token,
                state: CodexResetCreditAttemptState::Failed,
                upstream_request_id: Some("upstream-failed".to_string()),
                result_code: Some("credit_not_available".to_string()),
                windows_reset: Some(0),
                sanitized_error: Some("credit unavailable".to_string()),
            })
            .await
            .expect("finish failed claim");
        assert!(matches!(
            failed,
            CodexResetCreditFinishOutcome::Finished(ref result)
                if result.state == CodexResetCreditAttemptState::Failed
        ));

        let replay = repo
            .claim_codex_reset_credit_attempt(reset_credit_claim_request(
                "retryable-key",
                None,
                60_000,
            ))
            .await
            .expect("replay failed claim");
        assert!(matches!(
            replay,
            CodexResetCreditClaimOutcome::Replay(ref result)
                if result.state == CodexResetCreditAttemptState::Failed
                    && result.result_code.as_deref() == Some("credit_not_available")
                    && result.sanitized_error.as_deref() == Some("credit unavailable")
        ));
    }

    async fn seed_test_key_bundle(database_url: &str) -> anyhow::Result<()> {
        let client = SqlxClient::connect(database_url)
            .await
            .context("connect postgres test database")?;
        let key_hash = format!("{:x}", Sha256::digest(b"secret"));
        client
            .execute(
                "INSERT INTO llm_keys (
                    key_id, name, secret, key_hash, status, provider_type, protocol_family,
                    public_visible, quota_billable_limit, created_at_ms, updated_at_ms
                 ) VALUES (
                    'key-1', 'external', 'secret', $1, 'active', 'codex', 'openai',
                    TRUE, 1000, 1700000000000, 1700000000000
                 )",
                &[&key_hash],
            )
            .await
            .context("insert postgres test key row")?;
        client
            .batch_execute(
                "INSERT INTO llm_key_route_config (
                    key_id, route_strategy, fixed_account_name, auto_account_names_json,
                    account_group_id, model_name_map_json, request_max_concurrency,
                    request_min_start_interval_ms, codex_fast_enabled,
                    kiro_request_validation_enabled, kiro_cache_estimation_enabled,
                    kiro_zero_cache_debug_enabled, kiro_full_request_logging_enabled,
                    kiro_cache_policy_override_json,
                    kiro_billable_model_multipliers_override_json
                 ) VALUES (
                    'key-1', NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                    TRUE, FALSE, FALSE, FALSE, FALSE, NULL, NULL
                 );
                 INSERT INTO llm_key_usage_rollups (
                    key_id, input_uncached_tokens, input_cached_tokens, output_tokens,
                    billable_tokens, credit_total, credit_missing_events, last_used_at_ms,
                    updated_at_ms
                 ) VALUES (
                    'key-1', 0, 0, 0, 0, '0', 0, NULL, 1700000000000
                 );",
            )
            .await
            .context("insert postgres test key config rows")?;
        client.close().await;
        Ok(())
    }

    #[derive(Serialize)]
    struct TestLegacyJsonUsageRollupBatch<'a> {
        batch_id: &'a str,
        source_node_id: &'a Option<String>,
        created_at_ms: i64,
        source_event_count: u64,
        deltas: &'a [KeyUsageRollupDelta],
    }

    fn legacy_json_rollup_digest(batch: &UsageRollupBatch) -> String {
        let legacy = TestLegacyJsonUsageRollupBatch {
            batch_id: &batch.batch_id,
            source_node_id: &batch.source_node_id,
            created_at_ms: batch.created_at_ms,
            source_event_count: batch.source_event_count,
            deltas: &batch.deltas,
        };
        let bytes = serde_json::to_vec(&legacy).expect("encode legacy digest");
        format!("{:x}", Sha256::digest(bytes))
    }

    async fn seed_test_kiro_key_page_fixture(database_url: &str) -> anyhow::Result<()> {
        let client = SqlxClient::connect(database_url)
            .await
            .context("connect postgres test database")?;
        let key_hash_new = format!("{:x}", Sha256::digest(b"kiro-secret-new"));
        let key_hash_mid = format!("{:x}", Sha256::digest(b"kiro-secret-mid"));
        let key_hash_old = format!("{:x}", Sha256::digest(b"kiro-secret-old"));
        client
            .batch_execute(&format!(
                "INSERT INTO llm_keys (
                        key_id, name, secret, key_hash, status, provider_type, protocol_family,
                        public_visible, quota_billable_limit, created_at_ms, updated_at_ms
                     ) VALUES
                        ('kiro-key-new', 'kiro-new', 'kiro-secret-new', '{key_hash_new}', \
                 'active', 'kiro', 'anthropic', TRUE, 1000, 300, 300),
                        ('kiro-key-mid', 'kiro-mid', 'kiro-secret-mid', '{key_hash_mid}', \
                 'active', 'kiro', 'anthropic', TRUE, 1000, 200, 200),
                        ('kiro-key-old', 'kiro-old', 'kiro-secret-old', '{key_hash_old}', \
                 'active', 'kiro', 'anthropic', TRUE, 1000, 100, 100);
                     INSERT INTO llm_key_route_config (
                        key_id, route_strategy, fixed_account_name, auto_account_names_json,
                        account_group_id, preferred_pool_strategy, model_name_map_json,
                        request_max_concurrency, request_min_start_interval_ms, codex_fast_enabled,
                        kiro_request_validation_enabled, kiro_cache_estimation_enabled,
                        kiro_zero_cache_debug_enabled, kiro_full_request_logging_enabled,
                        kiro_cache_policy_override_json,
                        kiro_billable_model_multipliers_override_json
                     ) VALUES
                        ('kiro-key-new', 'auto', NULL, NULL, NULL, 'credit_first', NULL, NULL, \
                 NULL, TRUE, TRUE, TRUE, FALSE, FALSE, NULL, NULL),
                        ('kiro-key-mid', 'fixed', 'kiro-a', NULL, 'group-beta', 'balanced', NULL, \
                 NULL, NULL, TRUE, TRUE, TRUE, FALSE, FALSE, NULL, NULL),
                        ('kiro-key-old', 'auto', NULL, '[\"kiro-a\", \"kiro-d\", \
                 \"kiro-a\"]'::jsonb, NULL, 'balanced', NULL, NULL, NULL, TRUE, TRUE, TRUE, \
                 FALSE, FALSE, NULL, NULL);
                     INSERT INTO llm_key_usage_rollups (
                        key_id, input_uncached_tokens, input_cached_tokens, output_tokens,
                        billable_tokens, credit_total, credit_missing_events, last_used_at_ms,
                        updated_at_ms
                     ) VALUES
                        ('kiro-key-new', 0, 0, 0, 0, '0', 0, NULL, 300),
                        ('kiro-key-mid', 0, 0, 0, 0, '0', 0, NULL, 200),
                        ('kiro-key-old', 0, 0, 0, 0, '0', 0, NULL, 100);
                     INSERT INTO llm_account_groups (
                        group_id, provider_type, name, account_names_json, created_at_ms, \
                 updated_at_ms
                     ) VALUES
                        ('group-beta', 'kiro', 'group-beta', '[\"kiro-b\", \"kiro-c\", \
                 \"kiro-b\"]'::jsonb, 10, 10);
                     INSERT INTO llm_kiro_accounts (
                        account_name, auth_method, account_id, profile_arn, user_id,
                        status, auth_json, max_concurrency, min_start_interval_ms,
                        proxy_config_id, last_refresh_at_ms, last_error, created_at_ms, \
                 updated_at_ms
                     ) VALUES
                        ('kiro-a', 'social', NULL, NULL, NULL, 'active', '{{}}'::jsonb, 1, 0, \
                 NULL, NULL, NULL, 10, 10),
                        ('kiro-b', 'social', NULL, NULL, NULL, 'active', '{{}}'::jsonb, 1, 0, \
                 NULL, NULL, NULL, 20, 20),
                        ('kiro-c', 'social', NULL, NULL, NULL, 'active', \
                 '{{\"disabled\":true}}'::jsonb, 1, 0, NULL, NULL, NULL, 30, 30),
                        ('kiro-d', 'social', NULL, NULL, NULL, 'active', '{{}}'::jsonb, 1, 0, \
                 NULL, NULL, NULL, 40, 40);
                     INSERT INTO llm_kiro_status_cache (
                        account_name, status, balance_json, cache_json, refreshed_at_ms,
                        expires_at_ms, last_error
                     ) VALUES
                        ('kiro-a', 'active', \
                 '{{\"current_usage\":60.0,\"usage_limit\":100.0,\"remaining\":40.0,\"\
                 next_reset_at\":null,\"subscription_title\":\"Pro\"}}'::jsonb, '{{}}'::jsonb, 1, \
                 2, NULL),
                        ('kiro-b', 'active', \
                 '{{\"current_usage\":50.0,\"usage_limit\":200.0,\"remaining\":150.0,\"\
                 next_reset_at\":null,\"subscription_title\":\"Pro\"}}'::jsonb, '{{}}'::jsonb, 1, \
                 2, NULL),
                        ('kiro-c', 'active', 'null'::jsonb, '{{}}'::jsonb, 1, 2, NULL),
                        ('kiro-d', 'active', \
                 '{{\"current_usage\":210.0,\"usage_limit\":300.0,\"remaining\":90.0,\"\
                 next_reset_at\":null,\"subscription_title\":\"Pro\"}}'::jsonb, '{{}}'::jsonb, 1, \
                 2, NULL);"
            ))
            .await
            .context("seed postgres kiro key page fixture")?;
        client.close().await;
        Ok(())
    }

    async fn seed_test_kiro_account_page_fixture(database_url: &str) -> anyhow::Result<()> {
        let client = SqlxClient::connect(database_url)
            .await
            .context("connect postgres test database")?;
        client
            .batch_execute(
                "INSERT INTO llm_kiro_accounts (
                    account_name, auth_method, account_id, profile_arn, user_id,
                    status, auth_json, max_concurrency, min_start_interval_ms,
                    proxy_config_id, last_refresh_at_ms, last_error, created_at_ms,
                    updated_at_ms
                 ) VALUES
                    (
                        'kiro-credit', 'social', NULL, NULL, 'user-credit', 'active',
                        '{\"poolStrategy\":\"credit_first\",\"region\":\"us-east-1\"}'::jsonb,
                        1, 0, NULL, NULL, NULL, 20, 20
                    ),
                    (
                        'kiro-balanced', 'social', NULL, NULL, 'user-balanced', 'active',
                        '{\"poolStrategy\":\"balanced\",\"region\":\"us-east-1\"}'::jsonb,
                        1, 0, NULL, NULL, NULL, 10, 10
                    );",
            )
            .await
            .context("insert postgres kiro account page fixture")?;
        client.close().await;
        Ok(())
    }

    async fn seed_test_codex_account_page_fixture(database_url: &str) -> anyhow::Result<()> {
        let client = SqlxClient::connect(database_url)
            .await
            .context("connect postgres test database")?;
        client
            .batch_execute(
                r#"
                INSERT INTO llm_codex_accounts (
                    account_name, account_id, email, status, auth_json, settings_json,
                    last_refresh_at_ms, last_error, created_at_ms, updated_at_ms
                ) VALUES
                    (
                        'codex-new', 'acct-new', NULL, 'active',
                        '{"access_token":"token-new"}'::jsonb,
                        '{"auth_refresh_enabled":true,"map_gpt53_codex_to_spark":false,
                          "route_weight_tier":"auto","proxy_mode":"inherit",
                          "default_environment":{"version":1,
                            "cwd":"/workspace/ws-new","workspace_roots":["/workspace/ws-new"],
                            "shell":"bash","timezone":"UTC"}}'::jsonb,
                        290, NULL, 300, 300
                    ),
                    (
                        'codex-mid', 'acct-mid', NULL, 'disabled',
                        '{"access_token":"token-mid"}'::jsonb,
                        '{"auth_refresh_enabled":true,"map_gpt53_codex_to_spark":false,
                          "route_weight_tier":"free","proxy_mode":"inherit"}'::jsonb,
                        190, NULL, 200, 200
                    ),
                    (
                        'codex-old', 'acct-old', NULL, 'active',
                        '{"access_token":"token-old"}'::jsonb,
                        '{"auth_refresh_enabled":true,"map_gpt53_codex_to_spark":false,
                          "route_weight_tier":"plus","proxy_mode":"inherit"}'::jsonb,
                        90, 'refresh failed', 100, 100
                    );
                INSERT INTO llm_codex_status_cache (id, snapshot_json, updated_at_ms)
                VALUES (
                    'default',
                    '{
                        "status":"ready",
                        "refresh_interval_seconds":300,
                        "last_checked_at":400,
                        "last_success_at":400,
                        "source_url":"https://chatgpt.com/backend-api/codex/models",
                        "error_message":null,
                        "accounts":[
                            {
                                "name":"codex-new",
                                "status":"active",
                                "plan_type":"Pro",
                                "primary_remaining_percent":70.0,
                                "secondary_remaining_percent":80.0,
                                "last_usage_checked_at":400,
                                "last_usage_success_at":400,
                                "usage_error_message":null
                            },
                            {
                                "name":"codex-mid",
                                "status":"active",
                                "plan_type":"Pro",
                                "primary_remaining_percent":55.0,
                                "secondary_remaining_percent":60.0,
                                "last_usage_checked_at":400,
                                "last_usage_success_at":400,
                                "usage_error_message":null
                            },
                            {
                                "name":"codex-old",
                                "status":"active",
                                "plan_type":"Plus",
                                "primary_remaining_percent":20.0,
                                "secondary_remaining_percent":10.0,
                                "last_usage_checked_at":400,
                                "last_usage_success_at":400,
                                "usage_error_message":null
                            }
                        ],
                        "buckets":[]
                    }'::jsonb,
                    400
                );
                "#,
            )
            .await
            .context("seed postgres codex account page fixture")?;
        client.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn connect_without_migrations_does_not_attach_dispatch_cache() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        let repo =
            super::PostgresControlRepository::connect_without_migrations(&database_url, None)
                .await
                .expect("connect postgres without migrations");
        assert!(
            repo.local_dispatch().is_none(),
            "non-API connect path must not attach the in-process dispatch replica"
        );
    }

    #[tokio::test]
    async fn postgres_repository_reads_runtime_config_and_authenticates_key() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        seed_test_key_bundle(&database_url)
            .await
            .expect("seed postgres test key bundle");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");

        let config = repo
            .get_admin_runtime_config()
            .await
            .expect("runtime config");
        assert_eq!(
            config.codex_client_version.as_str(),
            super::core_store::DEFAULT_CODEX_CLIENT_VERSION
        );
        assert_eq!(config.global_request_rpm_limit, 240);
        assert_eq!(config.kiro_rate_limit_cooldown_seconds, 30);

        let key = repo
            .authenticate_bearer_secret("secret")
            .await
            .expect("lookup result")
            .expect("key must exist");
        assert_eq!(key.key_name, "external");

        // An empty database returns defaults without persisting a config row.
        // Seed that row before exercising an upgrade of existing configuration.
        let mut config = config;
        config.global_request_rpm_limit = 317;
        config.kiro_rate_limit_cooldown_seconds = 61;
        let fallback_targets = vec![super::core_store::ModerationFallbackTarget {
            provider_type: "antigravity".into(),
            base_url: "http://127.0.0.1:19095".into(),
            api_key: "test-fallback-secret".into(),
            model: "gemini-3.8-flash-tiered".into(),
        }];
        config.moderation_fallback_additional_targets = fallback_targets.clone();
        repo.update_admin_runtime_config(config)
            .await
            .expect("persist test configuration");
        assert_eq!(
            repo.get_admin_runtime_config()
                .await
                .expect("reload config")
                .global_request_rpm_limit,
            317,
        );
        let reconnected = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("reconnect config repository");
        assert_eq!(
            reconnected
                .get_admin_runtime_config()
                .await
                .expect("reload cooldown")
                .kiro_rate_limit_cooldown_seconds,
            61
        );
        assert_eq!(
            reconnected
                .get_admin_runtime_config()
                .await
                .expect("reload runtime fallback configuration")
                .moderation_fallback_additional_targets,
            fallback_targets
        );
        let migration = llm_access_migrations::postgres_migrations()
            .iter()
            .find(|migration| migration.version == 81)
            .expect("CLI version migration");
        let pool = sqlx_postgres::PgPool::connect(&database_url)
            .await
            .expect("test pool");
        for (before, after) in [
            ("0.153.0", "0.153.4"),
            ("0.153.4", "0.153.4"),
            ("0.154.0", "0.154.0"),
            ("0.155.1", "0.155.1"),
            ("custom-build", "custom-build"),
        ] {
            sqlx_core::query::query("UPDATE llm_runtime_config SET codex_client_version = $1")
                .bind(before)
                .execute(&pool)
                .await
                .expect("set test version");
            sqlx_core::raw_sql::raw_sql(migration.sql)
                .execute(&pool)
                .await
                .expect("migrate version");
            let actual: String = sqlx_core::query_scalar::query_scalar(
                "SELECT codex_client_version FROM llm_runtime_config LIMIT 1",
            )
            .fetch_one(&pool)
            .await
            .expect("read migrated version");
            assert_eq!(actual, after);
        }
        pool.close().await;
    }

    #[tokio::test]
    async fn postgres_repository_skips_missing_kiro_model_group_preference() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        let client = SqlxClient::connect(&database_url)
            .await
            .expect("connect postgres test database");
        let key_hash = format!("{:x}", Sha256::digest(b"kiro-secret"));
        client
            .execute(
                "INSERT INTO llm_keys (
                    key_id, name, secret, key_hash, status, provider_type, protocol_family,
                    public_visible, quota_billable_limit, created_at_ms, updated_at_ms
                 ) VALUES (
                    'kiro-key', 'kiro', 'kiro-secret', $1, 'active', 'kiro', 'anthropic',
                    TRUE, 1000, 1700000000000, 1700000000000
                 )",
                &[&key_hash],
            )
            .await
            .expect("insert postgres kiro key");
        client
            .batch_execute(
                "INSERT INTO llm_key_route_config (
                    key_id, route_strategy, fixed_account_name, auto_account_names_json,
                    account_group_id, preferred_pool_strategy, model_name_map_json,
                    kiro_model_group_preferences_json, request_max_concurrency,
                    request_min_start_interval_ms, codex_fast_enabled,
                    kiro_request_validation_enabled, kiro_cache_estimation_enabled,
                    kiro_zero_cache_debug_enabled, kiro_full_request_logging_enabled,
                    kiro_cache_policy_override_json,
                    kiro_billable_model_multipliers_override_json
                 ) VALUES (
                    'kiro-key', 'auto', NULL, '[\"kiro-a\"]'::jsonb, NULL, 'balanced', NULL,
                    '{\"claude-sonnet-4\":\"missing-group\"}'::jsonb, NULL, NULL,
                    TRUE, FALSE, FALSE, FALSE, FALSE, NULL, NULL
                 );
                 INSERT INTO llm_key_usage_rollups (
                    key_id, input_uncached_tokens, input_cached_tokens, output_tokens,
                    billable_tokens, credit_total, credit_missing_events, last_used_at_ms,
                    updated_at_ms
                 ) VALUES (
                    'kiro-key', 0, 0, 0, 0, '0', 0, NULL, 1700000000000
                 );
                 INSERT INTO llm_kiro_accounts (
                    account_name, auth_method, account_id, profile_arn, user_id,
                    status, auth_json, max_concurrency, min_start_interval_ms,
                    proxy_config_id, last_refresh_at_ms, last_error, created_at_ms, updated_at_ms
                 ) VALUES (
                    'kiro-a', 'social', NULL, NULL, 'user-a', 'active', '{}'::jsonb,
                    1, 0, NULL, NULL, NULL, 1700000000000, 1700000000000
                 );",
            )
            .await
            .expect("insert postgres kiro route fixture");
        client.close().await;
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");

        let key = repo
            .authenticate_bearer_secret("kiro-secret")
            .await
            .expect("authenticate kiro key")
            .expect("kiro key must exist");
        let report = repo
            .resolve_kiro_route_candidates(&key)
            .await
            .expect("resolve kiro route candidates");

        assert_eq!(report.routes.len(), 1);
        assert_eq!(report.routes[0].account_name, "kiro-a");
        assert!(!report.routes[0]
            .model_group_preferred_account_names
            .contains_key("claude-sonnet-4"));
        assert_eq!(report.timing.candidate_count, 1);
    }

    #[tokio::test]
    async fn postgres_repository_manages_anthropic_upstream_channels_and_usage_rollups() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");

        let created = repo
            .create_admin_anthropic_upstream_channel(NewAdminAnthropicUpstreamChannel {
                name: "anthropic-a".to_string(),
                status: llm_access_core::store::KEY_STATUS_ACTIVE.to_string(),
                base_url: "https://api.anthropic.com/v1".to_string(),
                api_key: "sk-ant-test".to_string(),
                weight: 7,
                max_concurrency: 2,
                rpm_limit: 5,
                min_start_interval_ms: 25,
                cache_hit_rate_limits: vec![AnthropicCacheHitRateLimit {
                    min_context_tokens: 0,
                    max_cache_hit_rate_basis_points: 9_000,
                }],
                proxy_mode: "direct".to_string(),
                proxy_config_id: None,
                created_at_ms: 1_700_000_000_000,
            })
            .await
            .expect("create anthropic upstream channel");
        assert!(created.has_api_key);
        assert_eq!(created.weight, 7);
        assert_eq!(created.cache_hit_rate_limits[0].max_cache_hit_rate_basis_points, 9_000);
        assert!(created.models.is_empty());
        assert_eq!(created.last_models_status, None);
        assert_eq!(created.last_test_status, None);

        let updated = repo
            .patch_admin_anthropic_upstream_channel(
                "anthropic-a",
                AdminAnthropicUpstreamChannelPatch {
                    cache_hit_rate_limits: Some(vec![AnthropicCacheHitRateLimit {
                        min_context_tokens: 32_000,
                        max_cache_hit_rate_basis_points: 6_000,
                    }]),
                    updated_at_ms: 1_700_000_000_005,
                    ..AdminAnthropicUpstreamChannelPatch::default()
                },
            )
            .await
            .expect("patch anthropic upstream channel")
            .expect("patched channel exists");
        assert_eq!(updated.cache_hit_rate_limits[0].min_context_tokens, 32_000);

        let probe_target = repo
            .load_admin_anthropic_upstream_probe_target("anthropic-a")
            .await
            .expect("load probe target")
            .expect("probe target exists");
        assert_eq!(probe_target.name, "anthropic-a");
        assert_eq!(probe_target.base_url, "https://api.anthropic.com/v1");
        assert_eq!(probe_target.api_key, "sk-ant-test");
        assert_eq!(probe_target.proxy, None);
        assert_eq!(probe_target.proxy_error, None);
        assert_eq!(probe_target.last_test_at, None);

        let updated = repo
            .save_admin_anthropic_upstream_models_status(
                "anthropic-a",
                AdminAnthropicUpstreamModelsStatusUpdate {
                    model_ids: vec!["claude-sonnet-4-6".to_string()],
                    status: "ok".to_string(),
                    latency_ms: Some(25),
                    checked_at_ms: 1_700_000_000_030,
                    error: None,
                },
            )
            .await
            .expect("save models status")
            .expect("updated channel exists");
        assert_eq!(updated.models, vec!["claude-sonnet-4-6"]);
        assert_eq!(updated.last_models_status.as_deref(), Some("ok"));
        assert_eq!(updated.last_models_latency_ms, Some(25));
        assert_eq!(updated.last_models_checked_at, Some(1_700_000_000_030));
        assert_eq!(updated.last_models_error, None);

        let updated = repo
            .save_admin_anthropic_upstream_test_status(
                "anthropic-a",
                AdminAnthropicUpstreamTestStatusUpdate {
                    model: "claude-sonnet-4-6".to_string(),
                    status: "http_401".to_string(),
                    latency_ms: Some(31),
                    checked_at_ms: 1_700_000_000_040,
                    error: Some("upstream returned HTTP 401".to_string()),
                },
            )
            .await
            .expect("save test status")
            .expect("updated channel exists");
        assert_eq!(updated.last_test_model.as_deref(), Some("claude-sonnet-4-6"));
        assert_eq!(updated.last_test_status.as_deref(), Some("http_401"));
        assert_eq!(updated.last_test_latency_ms, Some(31));
        assert_eq!(updated.last_test_at, Some(1_700_000_000_040));
        assert_eq!(updated.last_test_error.as_deref(), Some("upstream returned HTTP 401"));

        repo.record_anthropic_upstream_channel_usage(
            "anthropic-a",
            AnthropicUpstreamChannelUsageDelta {
                input_uncached_tokens: 10,
                input_cached_tokens: 20,
                output_tokens: 30,
                billable_tokens: 40,
                usage_missing: false,
                used_at_ms: 1_700_000_000_010,
            },
        )
        .await
        .expect("record first channel usage");
        repo.record_anthropic_upstream_channel_usage(
            "anthropic-a",
            AnthropicUpstreamChannelUsageDelta {
                input_uncached_tokens: 1,
                input_cached_tokens: 2,
                output_tokens: 3,
                billable_tokens: 4,
                usage_missing: true,
                used_at_ms: 1_700_000_000_020,
            },
        )
        .await
        .expect("record second channel usage");

        let page = repo
            .list_admin_anthropic_upstream_channels_page(AdminPageRequest {
                limit: 10,
                offset: 0,
            })
            .await
            .expect("list anthropic upstream channels");
        assert_eq!(page.total, 1);
        let channel = &page.channels[0];
        assert_eq!(channel.name, "anthropic-a");
        assert_eq!(channel.usage.input_uncached_tokens, 11);
        assert_eq!(channel.usage.input_cached_tokens, 22);
        assert_eq!(channel.usage.output_tokens, 33);
        assert_eq!(channel.usage.billable_tokens, 44);
        assert_eq!(channel.usage.usage_missing_events, 1);
        assert_eq!(channel.usage.last_used_at, Some(1_700_000_000_020));
        assert_eq!(channel.models, vec!["claude-sonnet-4-6"]);
        assert_eq!(channel.last_test_status.as_deref(), Some("http_401"));

        let probe_target = repo
            .load_admin_anthropic_upstream_probe_target("anthropic-a")
            .await
            .expect("reload probe target")
            .expect("probe target exists");
        assert_eq!(probe_target.api_key, "sk-ant-test");
        assert_eq!(probe_target.proxy, None);
        assert_eq!(probe_target.proxy_error, None);
        assert_eq!(probe_target.last_test_at, Some(1_700_000_000_040));
    }

    #[tokio::test]
    async fn postgres_repository_applies_rollup_batches_idempotently() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        seed_test_key_bundle(&database_url)
            .await
            .expect("seed postgres test key bundle");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");
        let client = SqlxClient::connect(&database_url)
            .await
            .expect("connect postgres test database");
        client
            .batch_execute(
                r#"INSERT INTO llm_codex_accounts (
                    account_name, account_id, status, auth_json, settings_json,
                    created_at_ms, updated_at_ms
                ) VALUES (
                    'codex-usage', 'acct-usage', 'active',
                    '{"access_token":"token"}'::jsonb,
                    '{"auth_refresh_enabled":true,"route_weight_tier":"auto",
                      "proxy_mode":"inherit"}'::jsonb,
                    1700000000000, 1700000000000
                )"#,
            )
            .await
            .expect("seed account usage owner");
        client.close().await;
        let batch = UsageRollupBatch {
            batch_id: "rollup-idempotent-1".to_string(),
            source_node_id: Some("node-a".to_string()),
            created_at_ms: 1_700_000_000_010,
            source_event_count: 2,
            deltas: vec![KeyUsageRollupDelta {
                key_id: "key-1".to_string(),
                input_uncached_tokens: 3,
                input_cached_tokens: 5,
                output_tokens: 7,
                billable_tokens: 12,
                credit_total: 0.25,
                credit_missing_events: 1,
                last_used_at_ms: Some(1_700_000_000_020),
            }],
            last_used_at_ms_counts: Vec::new(),
            account_model_deltas: vec![AccountModelUsageRollupDelta {
                pricing_tier: "standard".to_string(),
                cache_write_input_tokens: 0,
                provider_type: "codex".to_string(),
                account_name: "codex-usage".to_string(),
                model: "gpt-5.6-sol".to_string(),
                input_uncached_tokens: 3,
                input_cached_tokens: 5,
                output_tokens: 7,
                billable_tokens: 12,
                usage_missing_events: 1,
                credit_total: 0.0,
                credit_missing_events: 0,
                credit_accounting_recorded: false,
                last_used_at_ms: Some(1_700_000_000_020),
            }],
        };

        let first = repo
            .apply_usage_rollup_batches(std::slice::from_ref(&batch))
            .await
            .expect("first rollup batch apply");
        let replay = repo
            .apply_usage_rollup_batches(std::slice::from_ref(&batch))
            .await
            .expect("rollup batch replay");

        assert_eq!(first.applied_batch_count, 1);
        assert_eq!(first.already_applied_batch_count, 0);
        assert_eq!(replay.applied_batch_count, 0);
        assert_eq!(replay.already_applied_batch_count, 1);

        let client = SqlxClient::connect(&database_url)
            .await
            .expect("connect postgres test database");
        let row = client
            .query_one(
                "SELECT input_uncached_tokens, input_cached_tokens, output_tokens,
                        billable_tokens, credit_total, credit_missing_events,
                        last_used_at_ms
                 FROM llm_key_usage_rollups
                 WHERE key_id = 'key-1'",
                &[],
            )
            .await
            .expect("load usage rollup row");
        assert_eq!(row.get::<_, i64>("input_uncached_tokens"), 3);
        assert_eq!(row.get::<_, i64>("input_cached_tokens"), 5);
        assert_eq!(row.get::<_, i64>("output_tokens"), 7);
        assert_eq!(row.get::<_, i64>("billable_tokens"), 12);
        assert_eq!(row.get::<_, String>("credit_total"), "0.25");
        assert_eq!(row.get::<_, i64>("credit_missing_events"), 1);
        assert_eq!(row.get::<_, Option<i64>>("last_used_at_ms"), Some(1_700_000_000_020));
        client.close().await;

        let usage = repo
            .get_admin_account_usage(ProviderType::Codex, "codex-usage")
            .await
            .expect("load account usage")
            .expect("account usage owner exists");
        assert_eq!(usage.input_uncached_tokens, 3);
        assert_eq!(usage.input_cached_tokens, 5);
        assert_eq!(usage.output_tokens, 7);
        assert_eq!(usage.usage_missing_events, 1);
        assert_eq!(usage.models.len(), 1);
        assert!((usage.total_cost_usd.expect("fully priced") - 0.000_227_5).abs() < 1e-12);
    }

    #[tokio::test]
    async fn postgres_repository_records_codex_image_usage_separately() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        seed_test_key_bundle(&database_url)
            .await
            .expect("seed postgres test key bundle");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");

        repo.record_codex_image_key_usage("key-1", Some(42), 1_700_000_000_100)
            .await
            .expect("record image token usage");
        repo.record_codex_image_key_usage("key-1", None, 1_700_000_000_120)
            .await
            .expect("record missing image usage");

        let key = repo
            .get_admin_key("key-1")
            .await
            .expect("load admin key")
            .expect("key exists");
        assert_eq!(key.codex_image_usage_tokens, 42);
        assert_eq!(key.codex_image_usage_missing_events, 1);
        assert_eq!(key.codex_image_last_used_at, Some(1_700_000_000_120));
        assert_eq!(key.usage_input_uncached_tokens, 0);
        assert_eq!(key.usage_output_tokens, 0);
        assert_eq!(key.remaining_billable, 1000);
    }

    #[tokio::test]
    async fn postgres_repository_accepts_legacy_json_rollup_marker_digest() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        seed_test_key_bundle(&database_url)
            .await
            .expect("seed postgres test key bundle");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");
        let batch = UsageRollupBatch {
            batch_id: "rollup-legacy-digest-1".to_string(),
            source_node_id: Some("node-a".to_string()),
            created_at_ms: 1_700_000_000_010,
            source_event_count: 2,
            deltas: vec![KeyUsageRollupDelta {
                key_id: "key-1".to_string(),
                input_uncached_tokens: 3,
                input_cached_tokens: 5,
                output_tokens: 7,
                billable_tokens: 12,
                credit_total: 0.25,
                credit_missing_events: 1,
                last_used_at_ms: Some(1_700_000_000_020),
            }],
            last_used_at_ms_counts: Vec::new(),
            account_model_deltas: Vec::new(),
        };
        let legacy_digest = legacy_json_rollup_digest(&batch);
        let client = SqlxClient::connect(&database_url)
            .await
            .expect("connect postgres test database");
        let source_event_count = i64::try_from(batch.source_event_count).expect("count fits");
        let delta_count = i64::try_from(batch.deltas.len()).expect("delta count fits");
        client
            .execute(
                "INSERT INTO llm_key_usage_rollup_applied_batches (
                    batch_id, digest, source_node_id, source_event_count,
                    delta_count, applied_at_ms
                 ) VALUES ($1, $2, $3, $4, $5, $6)",
                &[
                    &batch.batch_id,
                    &legacy_digest,
                    &batch.source_node_id,
                    &source_event_count,
                    &delta_count,
                    &1_700_000_000_030_i64,
                ],
            )
            .await
            .expect("insert legacy digest marker");

        let report = repo
            .apply_usage_rollup_batches(std::slice::from_ref(&batch))
            .await
            .expect("replay legacy digest marker");

        assert_eq!(report.applied_batch_count, 0);
        assert_eq!(report.already_applied_batch_count, 1);
        let row = client
            .query_one(
                "SELECT digest FROM llm_key_usage_rollup_applied_batches WHERE batch_id = $1",
                &[&batch.batch_id],
            )
            .await
            .expect("load upgraded marker");
        let upgraded_digest: String = row.get("digest");
        assert_ne!(upgraded_digest, legacy_digest);
        let row = client
            .query_one(
                "SELECT input_uncached_tokens, input_cached_tokens, output_tokens,
                        billable_tokens, credit_total, credit_missing_events,
                        last_used_at_ms
                 FROM llm_key_usage_rollups
                 WHERE key_id = 'key-1'",
                &[],
            )
            .await
            .expect("load unchanged usage rollup row");
        assert_eq!(row.get::<_, i64>("input_uncached_tokens"), 0);
        assert_eq!(row.get::<_, i64>("input_cached_tokens"), 0);
        assert_eq!(row.get::<_, i64>("output_tokens"), 0);
        assert_eq!(row.get::<_, i64>("billable_tokens"), 0);
        assert_eq!(row.get::<_, String>("credit_total"), "0");
        assert_eq!(row.get::<_, i64>("credit_missing_events"), 0);
        assert_eq!(row.get::<_, Option<i64>>("last_used_at_ms"), None);
        client.close().await;
    }

    #[tokio::test]
    async fn postgres_repository_prunes_old_rollup_batch_markers() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");
        let client = SqlxClient::connect(&database_url)
            .await
            .expect("connect postgres test database");
        let source_node_id: Option<String> = None;
        let source_event_count = 1_i64;
        let delta_count = 1_i64;
        for (batch_id, applied_at_ms) in [
            ("rollup-prune-old", 1_700_000_000_000_i64),
            ("rollup-prune-new", 1_700_000_010_000_i64),
        ] {
            let digest = format!("{batch_id}-digest");
            client
                .execute(
                    "INSERT INTO llm_key_usage_rollup_applied_batches (
                        batch_id, digest, source_node_id, source_event_count,
                        delta_count, applied_at_ms
                     ) VALUES ($1, $2, $3, $4, $5, $6)",
                    &[
                        &batch_id,
                        &digest,
                        &source_node_id,
                        &source_event_count,
                        &delta_count,
                        &applied_at_ms,
                    ],
                )
                .await
                .expect("insert marker");
        }

        let deleted = repo
            .prune_usage_rollup_batch_markers(1_700_000_005_000)
            .await
            .expect("prune old markers");

        assert_eq!(deleted, 1);
        let row = client
            .query_one(
                "SELECT count(*)::BIGINT AS count FROM llm_key_usage_rollup_applied_batches",
                &[],
            )
            .await
            .expect("count remaining markers");
        assert_eq!(row.get::<_, i64>("count"), 1);
        client.close().await;
    }

    #[tokio::test]
    async fn postgres_repository_accepts_optional_request_cache_config() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");

        let repo = super::PostgresControlRepository::connect(
            &database_url,
            Some(crate::request_cache::RequestCacheConfig {
                url: "redis://127.0.0.1:6379/0".to_string(),
                key_prefix: "llma:test".to_string(),
            }),
        )
        .await
        .expect("connect postgres repository with request cache");

        assert!(repo.request_cache.is_some());
    }

    #[tokio::test]
    async fn postgres_schedulable_kiro_fallback_query_accepts_limit() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");
        let rows = repo
            .list_kiro_schedulable_route_candidate_rows(None, 10)
            .await
            .expect("list schedulable kiro accounts");
        assert!(rows.len() <= 10);
        let empty = repo
            .list_kiro_schedulable_route_candidate_rows(Some(&[]), 10)
            .await
            .expect("empty name filter");
        assert!(empty.is_empty());
    }

    #[tokio::test]
    async fn postgres_schedulable_codex_fallback_query_accepts_limit() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");
        let rows = repo
            .list_codex_schedulable_route_candidate_rows(None, 10)
            .await
            .expect("list schedulable codex accounts");
        assert!(rows.len() <= 10);
        let empty = repo
            .list_codex_schedulable_route_candidate_rows(Some(&[]), 10)
            .await
            .expect("empty name filter");
        assert!(empty.is_empty());
    }

    #[tokio::test]
    async fn postgres_repository_resolves_proxy_configs_per_node_scope() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        let core_repo = super::PostgresControlRepository::connect_with_proxy_scope(
            &database_url,
            None,
            super::ProxyConfigScope::core(),
        )
        .await
        .expect("connect core postgres repository");
        let edge_repo = super::PostgresControlRepository::connect_with_proxy_scope(
            &database_url,
            None,
            super::ProxyConfigScope::node("edge-a"),
        )
        .await
        .expect("connect edge postgres repository");

        core_repo
            .create_admin_proxy_config(NewAdminProxyConfig {
                id: "proxy-slot-1".to_string(),
                name: "slot 1".to_string(),
                proxy_url: "http://core.proxy:1111".to_string(),
                proxy_username: Some("core-user".to_string()),
                proxy_password: Some("core-pass".to_string()),
                created_at_ms: 100,
            })
            .await
            .expect("create core proxy slot");

        let inherited = edge_repo
            .get_admin_proxy_config("proxy-slot-1")
            .await
            .expect("load inherited edge proxy")
            .expect("edge sees core slot");
        assert_eq!(inherited.proxy_url, "http://core.proxy:1111");
        assert_eq!(inherited.effective_source, "core");
        assert!(!inherited.has_node_override);

        let overridden = edge_repo
            .patch_admin_proxy_config("proxy-slot-1", AdminProxyConfigPatch {
                proxy_url: Some("http://edge.proxy:2222".to_string()),
                proxy_username: Some(Some("edge-user".to_string())),
                proxy_password: Some(Some("edge-pass".to_string())),
                status: Some("active".to_string()),
                updated_at_ms: 200,
                ..AdminProxyConfigPatch::default()
            })
            .await
            .expect("patch edge proxy override")
            .expect("edge proxy slot exists");
        assert_eq!(overridden.proxy_url, "http://edge.proxy:2222");
        assert_eq!(overridden.proxy_username.as_deref(), Some("edge-user"));
        assert_eq!(overridden.effective_source, "node_override");
        assert!(overridden.has_node_override);

        let core_after_override = core_repo
            .get_admin_proxy_config("proxy-slot-1")
            .await
            .expect("load core proxy")
            .expect("core slot exists");
        assert_eq!(core_after_override.proxy_url, "http://core.proxy:1111");
        assert_eq!(core_after_override.effective_source, "core");

        edge_repo
            .update_admin_proxy_binding("codex", Some("proxy-slot-1".to_string()))
            .await
            .expect("bind codex proxy slot");
        let edge_context = edge_repo
            .load_provider_proxy_resolution_context("codex")
            .await
            .expect("load edge proxy context");
        let fixed_proxy = super::resolve_provider_proxy_config_from_context(
            "fixed",
            Some("proxy-slot-1"),
            &edge_context,
        )
        .expect("resolve fixed edge proxy")
        .expect("fixed proxy present");
        assert_eq!(fixed_proxy.proxy_url, "http://edge.proxy:2222");
        assert_eq!(
            edge_context.binding.effective_proxy_url.as_deref(),
            Some("http://edge.proxy:2222")
        );

        let reset = edge_repo
            .reset_admin_proxy_config_override("proxy-slot-1")
            .await
            .expect("reset edge proxy override")
            .expect("edge proxy slot exists after reset");
        assert_eq!(reset.proxy_url, "http://core.proxy:1111");
        assert_eq!(reset.effective_source, "core");
        assert!(!reset.has_node_override);
    }

    #[tokio::test]
    async fn postgres_repository_records_proxy_endpoint_checks_per_node_scope() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        let core_repo = super::PostgresControlRepository::connect_with_proxy_scope(
            &database_url,
            None,
            super::ProxyConfigScope::core(),
        )
        .await
        .expect("connect core postgres repository");
        let edge_repo = super::PostgresControlRepository::connect_with_proxy_scope(
            &database_url,
            None,
            super::ProxyConfigScope::node("edge-a"),
        )
        .await
        .expect("connect edge postgres repository");

        core_repo
            .create_admin_proxy_config(NewAdminProxyConfig {
                id: "proxy-slot-1".to_string(),
                name: "slot 1".to_string(),
                proxy_url: "http://core.proxy:1111".to_string(),
                proxy_username: None,
                proxy_password: None,
                created_at_ms: 100,
            })
            .await
            .expect("create core proxy slot");

        core_repo
            .record_admin_proxy_endpoint_check(
                llm_access_core::store::AdminProxyEndpointCheckUpdate {
                    proxy_config_id: "proxy-slot-1".to_string(),
                    provider_type: "codex".to_string(),
                    target_url: "https://chatgpt.com/backend-api/codex/models".to_string(),
                    reachable: true,
                    status_code: Some(401),
                    latency_ms: 1234,
                    error_message: Some("unauthorized".to_string()),
                    checked_at_ms: 200,
                },
            )
            .await
            .expect("record core codex check");
        edge_repo
            .record_admin_proxy_endpoint_check(
                llm_access_core::store::AdminProxyEndpointCheckUpdate {
                    proxy_config_id: "proxy-slot-1".to_string(),
                    provider_type: "codex".to_string(),
                    target_url: "https://chatgpt.com/backend-api/codex/models".to_string(),
                    reachable: true,
                    status_code: Some(200),
                    latency_ms: 321,
                    error_message: None,
                    checked_at_ms: 250,
                },
            )
            .await
            .expect("record edge codex check");

        let core_checked = core_repo
            .get_admin_proxy_config("proxy-slot-1")
            .await
            .expect("load core checked proxy")
            .expect("core proxy exists");
        assert_eq!(
            core_checked
                .latest_codex_check
                .as_ref()
                .map(|check| check.latency_ms),
            Some(1234)
        );

        let edge_checked = edge_repo
            .get_admin_proxy_config("proxy-slot-1")
            .await
            .expect("load edge checked proxy")
            .expect("edge proxy exists");
        assert_eq!(
            edge_checked
                .latest_codex_check
                .as_ref()
                .map(|check| check.latency_ms),
            Some(321)
        );
        assert_eq!(edge_checked.effective_source, "core");
        assert!(!edge_checked.has_node_override);
    }

    #[tokio::test]
    async fn postgres_repository_persists_proxy_traffic_snapshots() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        let repo = super::PostgresControlRepository::connect_with_proxy_scope(
            &database_url,
            None,
            super::ProxyConfigScope::core(),
        )
        .await
        .expect("connect postgres repository");

        repo.create_admin_proxy_config(NewAdminProxyConfig {
            id: "proxy-slot-1".to_string(),
            name: "slot 1".to_string(),
            proxy_url: "http://core.proxy:1111".to_string(),
            proxy_username: None,
            proxy_password: None,
            created_at_ms: 100,
        })
        .await
        .expect("create proxy slot");

        let snapshot = AdminProxyTrafficSnapshot {
            refreshed_at_ms: 1_700_000_000_000,
            window_start_ms: 1_699_395_200_000,
            window_end_ms: 1_700_000_000_000,
            retention_days: 7,
            totals: ProxyTrafficTotals {
                event_count: 3,
                request_bytes: 11,
                response_bytes: 29,
                total_bytes: 40,
            },
        };
        repo.record_admin_proxy_traffic_snapshot("proxy-slot-1", snapshot.clone())
            .await
            .expect("record traffic snapshot")
            .expect("proxy exists");

        let listed = repo
            .list_admin_proxy_configs()
            .await
            .expect("list proxy configs");
        assert_eq!(
            listed[0].traffic_snapshot.as_ref().map(|item| item.totals),
            Some(snapshot.totals)
        );

        repo.delete_admin_proxy_config("proxy-slot-1")
            .await
            .expect("delete proxy config")
            .expect("deleted proxy exists");
        let client = SqlxClient::connect(&database_url)
            .await
            .expect("connect postgres test database");
        let row = client
            .query_one(
                "SELECT count(*)::BIGINT AS count FROM llm_proxy_config_traffic_snapshots",
                &[],
            )
            .await
            .expect("count traffic snapshots");
        assert_eq!(row.get::<_, i64>("count"), 0);
        client.close().await;
    }

    #[tokio::test]
    async fn postgres_repository_manages_moderation_keywords_and_bans() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");

        let now = 1_700_000_000_000;

        // Categories: bulk insert + code conflict dedup.
        let category_inserted = repo
            .add_moderation_categories(vec![
                NewModerationCategory {
                    code: "weapons".to_string(),
                    label: "Weapons".to_string(),
                    description: "Weapons and explosives.".to_string(),
                    severity: "critical".to_string(),
                    created_at_ms: now,
                },
                NewModerationCategory {
                    code: "fraud".to_string(),
                    label: "Fraud".to_string(),
                    description: String::new(),
                    severity: "high".to_string(),
                    created_at_ms: now,
                },
                NewModerationCategory {
                    code: "weapons".to_string(),
                    label: "dup".to_string(),
                    description: String::new(),
                    severity: "low".to_string(),
                    created_at_ms: now,
                },
            ])
            .await
            .expect("add moderation categories");
        assert_eq!(category_inserted, 2);
        assert_eq!(
            repo.list_moderation_categories()
                .await
                .expect("list categories")
                .len(),
            2
        );

        // Bulk keyword insert with categories: exercises the UNNEST array
        // binding, NULLIF(note, ''), category_codes JSONB, and ON CONFLICT dedup.
        let outcome = repo
            .add_moderation_keywords(vec![
                NewModerationKeyword {
                    keyword: "build a bomb".to_string(),
                    categories: vec!["weapons".to_string()],
                    note: Some("danger".to_string()),
                    source: "txt".to_string(),
                    created_at_ms: now,
                },
                NewModerationKeyword {
                    keyword: "free phrase".to_string(),
                    categories: Vec::new(),
                    note: None,
                    source: "json".to_string(),
                    created_at_ms: now,
                },
                NewModerationKeyword {
                    keyword: "build a bomb".to_string(),
                    categories: vec!["weapons".to_string()],
                    note: None,
                    source: "txt".to_string(),
                    created_at_ms: now,
                },
            ])
            .await
            .expect("add moderation keywords");
        assert_eq!(outcome.inserted, 2);
        assert_eq!(outcome.duplicates, 1);

        // Re-importing an existing keyword is skipped, not errored.
        let repeat = repo
            .add_moderation_keywords(vec![NewModerationKeyword {
                keyword: "build a bomb".to_string(),
                categories: vec!["weapons".to_string()],
                note: None,
                source: "txt".to_string(),
                created_at_ms: now,
            }])
            .await
            .expect("re-add moderation keyword");
        assert_eq!(repeat.inserted, 0);
        assert_eq!(repeat.duplicates, 1);

        let keywords = repo
            .list_moderation_keywords()
            .await
            .expect("list moderation keywords");
        assert_eq!(keywords.len(), 2);
        let bomb = keywords
            .iter()
            .find(|keyword| keyword.keyword == "build a bomb")
            .expect("bomb keyword present");
        assert_eq!(bomb.note.as_deref(), Some("danger"));
        assert_eq!(bomb.categories, vec!["weapons".to_string()]);
        let free = keywords
            .iter()
            .find(|keyword| keyword.keyword == "free phrase")
            .expect("free keyword present");
        let free_id = free.id;
        assert_eq!(free.note, None);
        assert!(free.categories.is_empty());

        let page = repo
            .list_moderation_keywords_page(
                AdminPageRequest {
                    limit: 1,
                    offset: 0,
                },
                &AdminModerationKeywordPageQuery::default(),
            )
            .await
            .expect("list first keyword page");
        assert_eq!(page.total, 2);
        assert_eq!(page.keywords.len(), 1);
        assert!(page.has_more);

        let searched = repo
            .list_moderation_keywords_page(
                AdminPageRequest {
                    limit: 10,
                    offset: 0,
                },
                &AdminModerationKeywordPageQuery {
                    search: Some("freephrase".to_string()),
                },
            )
            .await
            .expect("search compact keyword");
        assert_eq!(searched.total, 1);
        assert_eq!(searched.keywords[0].keyword, "free phrase");

        let allowlist_outcome = repo
            .add_moderation_allowlist_keywords(vec![
                NewModerationAllowlistKeyword {
                    keyword: "timeline vulnerability".to_string(),
                    note: Some("fictional chronology".to_string()),
                    source: "txt".to_string(),
                    created_at_ms: now,
                },
                NewModerationAllowlistKeyword {
                    keyword: "security disclosure".to_string(),
                    note: None,
                    source: "json".to_string(),
                    created_at_ms: now,
                },
                NewModerationAllowlistKeyword {
                    keyword: "timeline vulnerability".to_string(),
                    note: None,
                    source: "txt".to_string(),
                    created_at_ms: now,
                },
            ])
            .await
            .expect("add moderation allowlist keywords");
        assert_eq!(allowlist_outcome.inserted, 2);
        assert_eq!(allowlist_outcome.duplicates, 1);

        let allowlist = repo
            .list_moderation_allowlist_keywords()
            .await
            .expect("list moderation allowlist keywords");
        assert_eq!(allowlist.len(), 2);
        let timeline = allowlist
            .iter()
            .find(|keyword| keyword.keyword == "timeline vulnerability")
            .expect("timeline allowlist phrase");
        assert_eq!(timeline.note.as_deref(), Some("fictional chronology"));
        let timeline_id = timeline.id;
        let allowlist_page = repo
            .list_moderation_allowlist_keywords_page(
                AdminPageRequest {
                    limit: 10,
                    offset: 0,
                },
                &AdminModerationKeywordPageQuery {
                    search: Some("fictional".to_string()),
                },
            )
            .await
            .expect("search moderation allowlist keywords");
        assert_eq!(allowlist_page.total, 1);
        assert_eq!(allowlist_page.allowlist_keywords[0].keyword, "timeline vulnerability");
        assert_eq!(
            repo.delete_moderation_allowlist_keyword(timeline_id)
                .await
                .expect("delete moderation allowlist keyword")
                .expect("deleted allowlist row")
                .keyword,
            "timeline vulnerability"
        );
        assert!(repo
            .delete_moderation_allowlist_keyword(timeline_id)
            .await
            .expect("delete missing allowlist keyword")
            .is_none());

        // A referenced category cannot be deleted; an unreferenced one can.
        assert!(repo.delete_moderation_category("weapons").await.is_err());
        assert_eq!(
            repo.delete_moderation_category("fraud")
                .await
                .expect("delete unreferenced category")
                .expect("deleted category")
                .code,
            "fraud"
        );

        // Delete: RETURNING yields the removed row; a second delete is a no-op.
        let deleted = repo
            .delete_moderation_keyword(bomb.id)
            .await
            .expect("delete moderation keyword");
        assert_eq!(deleted.expect("deleted row").keyword, "build a bomb");
        assert!(repo
            .delete_moderation_keyword(bomb.id)
            .await
            .expect("delete missing keyword")
            .is_none());
        assert_eq!(
            repo.list_moderation_keywords()
                .await
                .expect("list after delete")
                .len(),
            1
        );

        // Banned hits: JSONB body + headers persisted, hit_key unique.
        let record = NewModerationBannedSession {
            review_confirmed: true,
            hit_key: "hit-1".to_string(),
            session_key: "kiro:key-1:sess-1".to_string(),
            provider: "kiro".to_string(),
            key_id: "key-1".to_string(),
            key_name: "external".to_string(),
            session_id: "sess-1".to_string(),
            matched_keyword: "build a bomb".to_string(),
            matched_categories: vec!["weapons".to_string()],
            matched_context: "…how to build a bomb now…".to_string(),
            match_start: 7,
            match_end: 19,
            match_prefix_sha256: "prefix-1".to_string(),
            keyword_set_hash: "keywords-v1".to_string(),
            endpoint: "/v1/messages".to_string(),
            model: "claude-sonnet-4".to_string(),
            client_ip: "127.0.0.1".to_string(),
            request_headers_json:
                r#"{"authorization":"<redacted>","content-type":"application/json"}"#.to_string(),
            request_body_json:
                r#"{"model":"claude-sonnet-4","messages":[{"role":"user","content":"how to build a bomb"}]}"#
                    .to_string(),
            banned_at_ms: now,
        };
        let mut unconfirmed = record.clone();
        unconfirmed.review_confirmed = false;
        assert!(repo
            .record_moderation_banned_session(unconfirmed)
            .await
            .expect("record unavailable reviewer"));
        assert!(
            !repo
                .load_moderation_runtime_snapshot()
                .await
                .expect("unconfirmed snapshot")
                .banned_sessions[0]
                .review_confirmed
        );
        assert!(repo
            .record_moderation_banned_session(record.clone())
            .await
            .expect("confirm existing ban"));
        // A duplicate confirmed hit does not insert or update another row.
        assert!(!repo
            .record_moderation_banned_session(record.clone())
            .await
            .expect("record duplicate banned session"));

        let second = NewModerationBannedSession {
            hit_key: "hit-2".to_string(),
            session_key: "codex:key-1:sess-2".to_string(),
            provider: "codex".to_string(),
            session_id: "sess-2".to_string(),
            ..record.clone()
        };
        assert!(repo
            .record_moderation_banned_session(second)
            .await
            .expect("record second banned session"));

        let banned = repo
            .list_moderation_banned_sessions(
                AdminPageRequest {
                    limit: 10,
                    offset: 0,
                },
                &AdminModerationBannedSessionPageQuery {
                    status: Some("banned".to_string()),
                    search: None,
                    exclude_upstream_policy: false,
                },
            )
            .await
            .expect("list banned sessions");
        assert_eq!(banned.total, 2);
        assert_eq!(banned.sessions.len(), 2);
        let snapshot = repo
            .load_moderation_runtime_snapshot()
            .await
            .expect("reload confirmed bans");
        assert_eq!(snapshot.banned_sessions.len(), 2);
        assert!(snapshot
            .banned_sessions
            .iter()
            .all(|ban| ban.review_confirmed));

        let hit_search = repo
            .list_moderation_banned_sessions(
                AdminPageRequest {
                    limit: 10,
                    offset: 0,
                },
                &AdminModerationBannedSessionPageQuery {
                    status: Some("all".to_string()),
                    search: Some("hit-1".to_string()),
                    exclude_upstream_policy: false,
                },
            )
            .await
            .expect("search banned sessions by hit key");
        assert_eq!(hit_search.total, 1);
        assert_eq!(hit_search.sessions[0].hit_key, "hit-1");

        let target = banned
            .sessions
            .iter()
            .find(|session| session.session_key == "kiro:key-1:sess-1")
            .expect("kiro session present");
        let detail = repo
            .get_moderation_banned_session(target.id)
            .await
            .expect("load banned session detail")
            .expect("banned session detail present");
        assert!(detail.request_body_json.contains("how to build a bomb"));
        assert!(detail.request_headers_json.contains("<redacted>"));
        assert_eq!(detail.session.matched_categories, vec!["weapons".to_string()]);

        // Review flow: unban records the note and flips the status filters.
        let updated = repo
            .set_moderation_banned_session_status(
                target.id,
                "unbanned",
                Some("false positive"),
                now + 1,
            )
            .await
            .expect("review banned session")
            .expect("reviewed session present");
        assert_eq!(updated.status, "unbanned");
        assert_eq!(updated.review_note.as_deref(), Some("false positive"));
        assert_eq!(updated.reviewed_at_ms, Some(now + 1));

        let still_banned = repo
            .list_moderation_banned_sessions(
                AdminPageRequest {
                    limit: 10,
                    offset: 0,
                },
                &AdminModerationBannedSessionPageQuery {
                    status: Some("banned".to_string()),
                    search: None,
                    exclude_upstream_policy: false,
                },
            )
            .await
            .expect("list still-banned sessions");
        assert_eq!(still_banned.total, 1);
        let unbanned = repo
            .list_moderation_banned_sessions(
                AdminPageRequest {
                    limit: 10,
                    offset: 0,
                },
                &AdminModerationBannedSessionPageQuery {
                    status: Some("unbanned".to_string()),
                    search: None,
                    exclude_upstream_policy: false,
                },
            )
            .await
            .expect("list unbanned sessions");
        assert_eq!(unbanned.total, 1);

        let followup_same_session = NewModerationBannedSession {
            hit_key: "hit-3".to_string(),
            matched_keyword: "carding tutorial".to_string(),
            matched_categories: vec!["cyber".to_string()],
            matched_context: "…carding tutorial…".to_string(),
            match_start: 40,
            match_end: 56,
            match_prefix_sha256: "prefix-2".to_string(),
            keyword_set_hash: "keywords-v1".to_string(),
            banned_at_ms: now + 2,
            ..record.clone()
        };
        assert!(repo
            .record_moderation_banned_session(followup_same_session)
            .await
            .expect("record follow-up hit for same session"));

        // Runtime snapshot mirrors the in-memory gate contract exactly.
        let snapshot = repo
            .load_moderation_runtime_snapshot()
            .await
            .expect("load moderation runtime snapshot");
        assert_eq!(snapshot.keywords.len(), 1);
        assert_eq!(snapshot.allowlist_keywords.len(), 1);
        assert_eq!(snapshot.allowlist_keywords[0].keyword, "security disclosure");
        let mut banned_sessions = snapshot
            .banned_sessions
            .into_iter()
            .map(|ban| (ban.session_key, ban.hit_key))
            .collect::<Vec<_>>();
        banned_sessions.sort();
        assert_eq!(banned_sessions, vec![
            ("codex:key-1:sess-2".to_string(), "hit-2".to_string()),
            ("kiro:key-1:sess-1".to_string(), "hit-3".to_string()),
        ]);
        assert_eq!(snapshot.suppressed_hits.len(), 1);
        assert_eq!(snapshot.suppressed_hits[0].hit_key, "hit-1");
        assert_eq!(snapshot.suppressed_hits[0].session_key, "kiro:key-1:sess-1");

        // Removing a keyword releases only unreviewed local bans. Reviewed
        // decisions and upstream-policy bans remain authoritative.
        let retired_keyword_hit = NewModerationBannedSession {
            hit_key: "hit-retired-keyword".to_string(),
            session_key: "codex:key-1:sess-retired-keyword".to_string(),
            provider: "codex".to_string(),
            session_id: "sess-retired-keyword".to_string(),
            matched_keyword: "free phrase".to_string(),
            matched_context: "…free phrase…".to_string(),
            match_start: 0,
            match_end: 11,
            match_prefix_sha256: "prefix-retired-keyword".to_string(),
            banned_at_ms: now + 3,
            ..record.clone()
        };
        assert!(repo
            .record_moderation_banned_session(retired_keyword_hit.clone())
            .await
            .expect("record hit for keyword retirement"));
        let reviewed_keyword_hit = NewModerationBannedSession {
            hit_key: "hit-reviewed-keyword".to_string(),
            session_key: "codex:key-1:sess-reviewed-keyword".to_string(),
            session_id: "sess-reviewed-keyword".to_string(),
            match_prefix_sha256: "prefix-reviewed-keyword".to_string(),
            banned_at_ms: now + 4,
            ..retired_keyword_hit
        };
        assert!(repo
            .record_moderation_banned_session(reviewed_keyword_hit)
            .await
            .expect("record reviewed hit for keyword retirement"));
        let reviewed_before_delete = repo
            .list_moderation_banned_sessions(
                AdminPageRequest {
                    limit: 10,
                    offset: 0,
                },
                &AdminModerationBannedSessionPageQuery {
                    status: Some("banned".to_string()),
                    search: Some("hit-reviewed-keyword".to_string()),
                    exclude_upstream_policy: false,
                },
            )
            .await
            .expect("load reviewed keyword hit before retirement");
        let reviewed_at_ms = now + 5;
        repo.set_moderation_banned_session_status(
            reviewed_before_delete.sessions[0].id,
            "banned",
            Some("automatic review kept ban"),
            reviewed_at_ms,
        )
        .await
        .expect("mark keyword hit reviewed and banned")
        .expect("reviewed keyword hit");
        let upstream_policy_hit = NewModerationBannedSession {
            hit_key: "hit-upstream-policy".to_string(),
            session_key: "codex:key-1:sess-upstream-policy".to_string(),
            provider: "codex".to_string(),
            session_id: "sess-upstream-policy".to_string(),
            matched_keyword: "free phrase".to_string(),
            matched_context: "…free phrase…".to_string(),
            match_start: 0,
            match_end: 11,
            match_prefix_sha256: "prefix-upstream-policy".to_string(),
            keyword_set_hash: "upstream-policy:cyber_policy".to_string(),
            banned_at_ms: now + 6,
            ..record.clone()
        };
        assert!(repo
            .record_moderation_banned_session(upstream_policy_hit)
            .await
            .expect("record upstream policy hit"));
        assert_eq!(
            repo.delete_moderation_keyword(free_id)
                .await
                .expect("delete keyword with active ban")
                .expect("deleted keyword")
                .keyword,
            "free phrase"
        );
        let retired = repo
            .list_moderation_banned_sessions(
                AdminPageRequest {
                    limit: 10,
                    offset: 0,
                },
                &AdminModerationBannedSessionPageQuery {
                    status: Some("all".to_string()),
                    search: Some("hit-retired-keyword".to_string()),
                    exclude_upstream_policy: false,
                },
            )
            .await
            .expect("load released keyword hit");
        assert_eq!(retired.total, 1);
        assert_eq!(retired.sessions[0].status, "unbanned");
        assert_eq!(retired.sessions[0].review_note.as_deref(), Some("moderation keyword deleted"));
        assert!(retired.sessions[0].reviewed_at_ms.is_some());
        let reviewed = repo
            .list_moderation_banned_sessions(
                AdminPageRequest {
                    limit: 10,
                    offset: 0,
                },
                &AdminModerationBannedSessionPageQuery {
                    status: Some("all".to_string()),
                    search: Some("hit-reviewed-keyword".to_string()),
                    exclude_upstream_policy: false,
                },
            )
            .await
            .expect("load reviewed keyword hit after keyword retirement");
        assert_eq!(reviewed.total, 1);
        assert_eq!(reviewed.sessions[0].status, "banned");
        assert_eq!(reviewed.sessions[0].review_note.as_deref(), Some("automatic review kept ban"));
        assert_eq!(reviewed.sessions[0].reviewed_at_ms, Some(reviewed_at_ms));
        let upstream_policy = repo
            .list_moderation_banned_sessions(
                AdminPageRequest {
                    limit: 10,
                    offset: 0,
                },
                &AdminModerationBannedSessionPageQuery {
                    status: Some("all".to_string()),
                    search: Some("hit-upstream-policy".to_string()),
                    exclude_upstream_policy: false,
                },
            )
            .await
            .expect("load upstream policy hit after keyword retirement");
        assert_eq!(upstream_policy.total, 1);
        assert_eq!(upstream_policy.sessions[0].status, "banned");

        let automatic_review_view = repo
            .list_moderation_banned_sessions(
                AdminPageRequest {
                    limit: 10,
                    offset: 0,
                },
                &AdminModerationBannedSessionPageQuery {
                    status: Some("banned".to_string()),
                    search: Some("hit-upstream-policy".to_string()),
                    exclude_upstream_policy: true,
                },
            )
            .await
            .expect("exclude upstream policy hits from automatic review view");
        assert_eq!(automatic_review_view.total, 0);

        // Content-group actions are never allowed to mutate an authoritative
        // upstream-policy ban. An administrator can still review that exact row
        // through set_moderation_banned_session_status.
        let protected_group = "a".repeat(64);
        repo.client
            .execute(
                "UPDATE llm_moderation_banned_sessions
                 SET content_group_key = $1
                 WHERE hit_key IN ('hit-3', 'hit-upstream-policy')",
                &[&protected_group],
            )
            .await
            .expect("group local and upstream policy hits");
        assert_eq!(
            repo.review_moderation_content_group(
                &protected_group,
                MODERATION_SESSION_STATUS_UNBANNED,
                Some("automatic group unban"),
                now + 7,
                None,
            )
            .await
            .expect("review protected content group"),
            1
        );
        let protected_upstream = repo
            .list_moderation_banned_sessions(
                AdminPageRequest {
                    limit: 10,
                    offset: 0,
                },
                &AdminModerationBannedSessionPageQuery {
                    status: Some("all".to_string()),
                    search: Some("hit-upstream-policy".to_string()),
                    exclude_upstream_policy: false,
                },
            )
            .await
            .expect("reload protected upstream policy hit");
        assert_eq!(protected_upstream.sessions[0].status, "banned");
    }

    #[tokio::test]
    async fn postgres_repository_updates_key_usage_rollups() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        seed_test_key_bundle(&database_url)
            .await
            .expect("seed postgres test key bundle");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");

        let event = llm_access_core::usage::UsageEvent {
            event_id: "evt-1".to_string(),
            created_at_ms: 1_700_000_000_001,
            provider_type: ProviderType::Codex,
            protocol_family: ProtocolFamily::OpenAi,
            key_id: "key-1".to_string(),
            key_name: "external".to_string(),
            account_name: Some("acct-1".to_string()),
            account_group_id_at_event: None,
            route_strategy_at_event: Some(RouteStrategy::Auto),
            request_method: "POST".to_string(),
            request_url: "https://ackingliu.top/v1/chat/completions".to_string(),
            endpoint: "/v1/chat/completions".to_string(),
            model: Some("gpt-4.1".to_string()),
            mapped_model: Some("gpt-4.1".to_string()),
            status_code: 200,
            request_body_bytes: Some(256),
            quota_failover_count: 0,
            retry: Default::default(),
            routing_diagnostics_json: None,
            input_uncached_tokens: 10,
            input_cached_tokens: 2,
            output_tokens: 5,
            billable_tokens: 15,
            credit_usage: Some("1.25".to_string()),
            usage_missing: false,
            credit_usage_missing: false,
            client_ip: "127.0.0.1".to_string(),
            ip_region: "local".to_string(),
            request_headers_json: "{}".to_string(),
            upstream_request: Default::default(),
            last_message_content: None,
            client_request_body_json: None,
            upstream_request_body_json: None,
            full_request_json: None,
            error_message: None,
            error_body: None,
            error_class: None,
            session_blocked: false,
            response_image_count: None,
            response_body: None,
            timing: llm_access_core::usage::UsageTiming {
                latency_ms: Some(120),
                ..Default::default()
            },
            stream: llm_access_core::usage::UsageStreamDetails::default(),
        };
        repo.apply_usage_rollup(&event)
            .await
            .expect("apply usage rollup");

        let key = repo
            .get_public_usage_key_by_secret("secret")
            .await
            .expect("load usage lookup key")
            .expect("public usage lookup row");
        assert_eq!(key.usage_billable_tokens, 15);
        assert_eq!(key.usage_credit_total, 1.25);
        assert_eq!(key.usage_credit_missing_events, 0);
        assert_eq!(key.last_used_at_ms, Some(1_700_000_000_001));
    }

    #[tokio::test]
    async fn postgres_repository_creates_account_contribution_request() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");

        repo.create_public_account_contribution_request(NewPublicAccountContributionRequest {
            request_id: "req-1".to_string(),
            account_name: "acct-1".to_string(),
            account_id: Some("acct-id-1".to_string()),
            id_token: "id-token".to_string(),
            access_token: "access-token".to_string(),
            refresh_token: "refresh-token".to_string(),
            requester_email: "user@example.com".to_string(),
            contributor_message: "hello".to_string(),
            github_id: None,
            frontend_page_url: None,
            show_on_public_wall: true,
            fingerprint: "fp".to_string(),
            client_ip: "127.0.0.1".to_string(),
            ip_region: "local".to_string(),
            created_at_ms: 1_700_000_000_100,
        })
        .await
        .expect("create account contribution request");

        let created = repo
            .get_admin_account_contribution_request("req-1")
            .await
            .expect("load request")
            .expect("request row");
        assert_eq!(created.status, "pending");
        assert_eq!(created.account_name, "acct-1");
        assert_eq!(created.account_id.as_deref(), Some("acct-id-1"));
    }

    #[test]
    fn aggregate_usage_rollup_deltas_merges_events() {
        let events = vec![
            llm_access_core::usage::UsageEvent {
                event_id: "evt-1".to_string(),
                created_at_ms: 10,
                provider_type: ProviderType::Codex,
                protocol_family: ProtocolFamily::OpenAi,
                key_id: "key-1".to_string(),
                key_name: "external".to_string(),
                account_name: None,
                account_group_id_at_event: None,
                route_strategy_at_event: None,
                request_method: "POST".to_string(),
                request_url: "https://ackingliu.top/v1/chat/completions".to_string(),
                endpoint: "/v1/chat/completions".to_string(),
                model: None,
                mapped_model: None,
                status_code: 200,
                request_body_bytes: None,
                quota_failover_count: 0,
                retry: Default::default(),
                routing_diagnostics_json: None,
                input_uncached_tokens: 10,
                input_cached_tokens: 1,
                output_tokens: 5,
                billable_tokens: 15,
                credit_usage: Some("1.25".to_string()),
                usage_missing: false,
                credit_usage_missing: false,
                client_ip: "127.0.0.1".to_string(),
                ip_region: "local".to_string(),
                request_headers_json: "{}".to_string(),
                upstream_request: Default::default(),
                last_message_content: None,
                client_request_body_json: None,
                upstream_request_body_json: None,
                full_request_json: None,
                error_message: None,
                error_body: None,
                error_class: None,
                session_blocked: false,
                response_image_count: None,
                response_body: None,
                timing: llm_access_core::usage::UsageTiming::default(),
                stream: llm_access_core::usage::UsageStreamDetails::default(),
            },
            llm_access_core::usage::UsageEvent {
                event_id: "evt-2".to_string(),
                created_at_ms: 25,
                provider_type: ProviderType::Codex,
                protocol_family: ProtocolFamily::OpenAi,
                key_id: "key-1".to_string(),
                key_name: "external".to_string(),
                account_name: None,
                account_group_id_at_event: None,
                route_strategy_at_event: None,
                request_method: "POST".to_string(),
                request_url: "https://ackingliu.top/v1/chat/completions".to_string(),
                endpoint: "/v1/chat/completions".to_string(),
                model: None,
                mapped_model: None,
                status_code: 200,
                request_body_bytes: None,
                quota_failover_count: 0,
                retry: Default::default(),
                routing_diagnostics_json: None,
                input_uncached_tokens: 4,
                input_cached_tokens: 0,
                output_tokens: 1,
                billable_tokens: 5,
                credit_usage: Some("0.5".to_string()),
                usage_missing: false,
                credit_usage_missing: true,
                client_ip: "127.0.0.1".to_string(),
                ip_region: "local".to_string(),
                request_headers_json: "{}".to_string(),
                upstream_request: Default::default(),
                last_message_content: None,
                client_request_body_json: None,
                upstream_request_body_json: None,
                full_request_json: None,
                error_message: None,
                error_body: None,
                error_class: None,
                session_blocked: false,
                response_image_count: None,
                response_body: None,
                timing: llm_access_core::usage::UsageTiming::default(),
                stream: llm_access_core::usage::UsageStreamDetails::default(),
            },
        ];

        let deltas = super::aggregate_usage_rollup_deltas(&events).expect("aggregate usage deltas");
        assert_eq!(deltas.len(), 1);
        let delta = &deltas[0];
        assert_eq!(delta.key_id, "key-1");
        assert_eq!(delta.input_uncached_tokens, 14);
        assert_eq!(delta.input_cached_tokens, 1);
        assert_eq!(delta.output_tokens, 6);
        assert_eq!(delta.billable_tokens, 20);
        assert_eq!(delta.credit_total, 1.75);
        assert_eq!(delta.credit_missing_events, 1);
        assert_eq!(delta.last_used_at_ms, Some(25));
    }

    #[tokio::test]
    async fn postgres_repository_batches_key_usage_rollups() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        seed_test_key_bundle(&database_url)
            .await
            .expect("seed postgres test key bundle");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");

        let first = llm_access_core::usage::UsageEvent {
            event_id: "evt-1".to_string(),
            created_at_ms: 1_700_000_000_001,
            provider_type: ProviderType::Codex,
            protocol_family: ProtocolFamily::OpenAi,
            key_id: "key-1".to_string(),
            key_name: "external".to_string(),
            account_name: Some("acct-1".to_string()),
            account_group_id_at_event: None,
            route_strategy_at_event: Some(RouteStrategy::Auto),
            request_method: "POST".to_string(),
            request_url: "https://ackingliu.top/v1/chat/completions".to_string(),
            endpoint: "/v1/chat/completions".to_string(),
            model: Some("gpt-4.1".to_string()),
            mapped_model: Some("gpt-4.1".to_string()),
            status_code: 200,
            request_body_bytes: Some(256),
            quota_failover_count: 0,
            retry: Default::default(),
            routing_diagnostics_json: None,
            input_uncached_tokens: 10,
            input_cached_tokens: 2,
            output_tokens: 5,
            billable_tokens: 15,
            credit_usage: Some("1.25".to_string()),
            usage_missing: false,
            credit_usage_missing: false,
            client_ip: "127.0.0.1".to_string(),
            ip_region: "local".to_string(),
            request_headers_json: "{}".to_string(),
            upstream_request: Default::default(),
            last_message_content: None,
            client_request_body_json: None,
            upstream_request_body_json: None,
            full_request_json: None,
            error_message: None,
            error_body: None,
            error_class: None,
            session_blocked: false,
            response_image_count: None,
            response_body: None,
            timing: llm_access_core::usage::UsageTiming {
                latency_ms: Some(120),
                ..Default::default()
            },
            stream: llm_access_core::usage::UsageStreamDetails::default(),
        };
        let second = llm_access_core::usage::UsageEvent {
            event_id: "evt-2".to_string(),
            created_at_ms: 1_700_000_000_101,
            input_uncached_tokens: 4,
            input_cached_tokens: 2,
            output_tokens: 1,
            billable_tokens: 5,
            credit_usage: Some("0.50".to_string()),
            ..first.clone()
        };

        repo.append_usage_events(&[first, second])
            .await
            .expect("append usage events");

        let key = repo
            .get_public_usage_key_by_secret("secret")
            .await
            .expect("load usage lookup key")
            .expect("public usage lookup row");
        assert_eq!(key.usage_input_uncached_tokens, 14);
        assert_eq!(key.usage_input_cached_tokens, 4);
        assert_eq!(key.usage_output_tokens, 6);
        assert_eq!(key.usage_billable_tokens, 20);
        assert_eq!(key.usage_credit_total, 1.75);
        assert_eq!(key.usage_credit_missing_events, 0);
        assert_eq!(key.last_used_at_ms, Some(1_700_000_000_101));
    }

    #[tokio::test]
    async fn postgres_repository_skips_missing_key_usage_rollups() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        seed_test_key_bundle(&database_url)
            .await
            .expect("seed postgres test key bundle");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");

        let existing = llm_access_core::usage::UsageEvent {
            event_id: "evt-existing".to_string(),
            created_at_ms: 1_700_000_000_001,
            provider_type: ProviderType::Codex,
            protocol_family: ProtocolFamily::OpenAi,
            key_id: "key-1".to_string(),
            key_name: "external".to_string(),
            account_name: Some("acct-1".to_string()),
            account_group_id_at_event: None,
            route_strategy_at_event: Some(RouteStrategy::Auto),
            request_method: "POST".to_string(),
            request_url: "https://ackingliu.top/v1/chat/completions".to_string(),
            endpoint: "/v1/chat/completions".to_string(),
            model: Some("gpt-4.1".to_string()),
            mapped_model: Some("gpt-4.1".to_string()),
            status_code: 200,
            request_body_bytes: Some(256),
            quota_failover_count: 0,
            retry: Default::default(),
            routing_diagnostics_json: None,
            input_uncached_tokens: 10,
            input_cached_tokens: 2,
            output_tokens: 5,
            billable_tokens: 15,
            credit_usage: Some("1.25".to_string()),
            usage_missing: false,
            credit_usage_missing: false,
            client_ip: "127.0.0.1".to_string(),
            ip_region: "local".to_string(),
            request_headers_json: "{}".to_string(),
            upstream_request: Default::default(),
            last_message_content: None,
            client_request_body_json: None,
            upstream_request_body_json: None,
            full_request_json: None,
            error_message: None,
            error_body: None,
            error_class: None,
            session_blocked: false,
            response_image_count: None,
            response_body: None,
            timing: llm_access_core::usage::UsageTiming {
                latency_ms: Some(120),
                ..Default::default()
            },
            stream: llm_access_core::usage::UsageStreamDetails::default(),
        };
        let missing = llm_access_core::usage::UsageEvent {
            event_id: "evt-missing".to_string(),
            key_id: "deleted-key".to_string(),
            key_name: "deleted".to_string(),
            input_uncached_tokens: 99,
            input_cached_tokens: 1,
            output_tokens: 7,
            billable_tokens: 107,
            credit_usage: Some("9.99".to_string()),
            ..existing.clone()
        };

        repo.append_usage_events(&[existing, missing])
            .await
            .expect("append usage events with a missing key");

        let key = repo
            .get_public_usage_key_by_secret("secret")
            .await
            .expect("load usage lookup key")
            .expect("public usage lookup row");
        assert_eq!(key.usage_input_uncached_tokens, 10);
        assert_eq!(key.usage_input_cached_tokens, 2);
        assert_eq!(key.usage_output_tokens, 5);
        assert_eq!(key.usage_billable_tokens, 15);
        assert_eq!(key.usage_credit_total, 1.25);
        assert_eq!(key.last_used_at_ms, Some(1_700_000_000_001));
    }

    #[tokio::test]
    async fn postgres_repository_lists_kiro_key_pages_with_candidate_credit_summaries() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        seed_test_kiro_key_page_fixture(&database_url)
            .await
            .expect("seed postgres kiro key page fixture");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");

        let first_page = repo
            .list_admin_keys_page(Some("kiro"), llm_access_core::store::AdminPageRequest {
                limit: 2,
                offset: 0,
            })
            .await
            .expect("list first kiro key page");
        assert_eq!(first_page.total, 3);
        assert!(first_page.has_more);
        assert_eq!(
            first_page
                .keys
                .iter()
                .map(|key| key.id.as_str())
                .collect::<Vec<_>>(),
            ["kiro-key-new", "kiro-key-mid"]
        );
        let newest_summary = first_page.keys[0]
            .kiro_candidate_credit_summary
            .expect("newest key candidate summary");
        assert_eq!(first_page.keys[0].preferred_pool_strategy, "credit_first");
        assert_eq!(newest_summary.candidate_count, 4);
        assert_eq!(newest_summary.enabled_candidate_count, 3);
        assert_eq!(newest_summary.disabled_candidate_count, 1);
        assert_eq!(newest_summary.preferred_pool_candidate_count, 0);
        assert_eq!(newest_summary.loaded_balance_count, 3);
        assert_eq!(newest_summary.missing_balance_count, 1);
        assert_eq!(newest_summary.total_limit, 600.0);
        assert_eq!(newest_summary.total_remaining, 280.0);
        let middle_summary = first_page.keys[1]
            .kiro_candidate_credit_summary
            .expect("middle key candidate summary");
        assert_eq!(middle_summary.candidate_count, 2);
        assert_eq!(middle_summary.enabled_candidate_count, 1);
        assert_eq!(middle_summary.disabled_candidate_count, 1);
        assert_eq!(middle_summary.preferred_pool_candidate_count, 2);
        assert_eq!(middle_summary.loaded_balance_count, 1);
        assert_eq!(middle_summary.missing_balance_count, 1);
        assert_eq!(middle_summary.total_limit, 200.0);
        assert_eq!(middle_summary.total_remaining, 150.0);

        let second_page = repo
            .list_admin_keys_page(Some("kiro"), llm_access_core::store::AdminPageRequest {
                limit: 2,
                offset: 2,
            })
            .await
            .expect("list second kiro key page");
        assert_eq!(second_page.total, 3);
        assert!(!second_page.has_more);
        assert_eq!(second_page.keys.len(), 1);
        assert_eq!(second_page.keys[0].id, "kiro-key-old");
        let oldest_summary = second_page.keys[0]
            .kiro_candidate_credit_summary
            .expect("oldest key candidate summary");
        assert_eq!(oldest_summary.candidate_count, 2);
        assert_eq!(oldest_summary.enabled_candidate_count, 2);
        assert_eq!(oldest_summary.disabled_candidate_count, 0);
        assert_eq!(oldest_summary.preferred_pool_candidate_count, 2);
        assert_eq!(oldest_summary.loaded_balance_count, 2);
        assert_eq!(oldest_summary.missing_balance_count, 0);
        assert_eq!(oldest_summary.total_limit, 400.0);
        assert_eq!(oldest_summary.total_remaining, 130.0);
    }

    #[tokio::test]
    async fn postgres_repository_preserves_kiro_account_pool_strategy_on_pages() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        seed_test_kiro_account_page_fixture(&database_url)
            .await
            .expect("seed postgres kiro account page fixture");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");

        let page = repo
            .list_admin_kiro_accounts_page(AdminPageRequest {
                limit: 10,
                offset: 0,
            })
            .await
            .expect("list kiro account page");
        let credit_account = page
            .accounts
            .iter()
            .find(|account| account.name == "kiro-credit")
            .expect("credit account");
        assert_eq!(
            credit_account.pool_strategy,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST
        );

        let filtered = repo
            .list_admin_kiro_accounts_filtered_page(
                &llm_access_core::store::AdminKiroAccountPageQuery {
                    prefix: Some("kiro-credit".to_string()),
                    ..llm_access_core::store::AdminKiroAccountPageQuery::default()
                },
                AdminPageRequest {
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .expect("list filtered kiro account page");
        assert_eq!(filtered.accounts.len(), 1);
        assert_eq!(
            filtered.accounts[0].pool_strategy,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST
        );
    }

    #[tokio::test]
    async fn postgres_repository_lists_filtered_codex_account_pages() {
        let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
            return;
        };
        let _guard = test_db_guard().await;
        reset_test_db(&database_url)
            .await
            .expect("reset postgres test database");
        seed_test_codex_account_page_fixture(&database_url)
            .await
            .expect("seed postgres codex account page fixture");
        let repo = super::PostgresControlRepository::connect(&database_url, None)
            .await
            .expect("connect postgres repository");

        let default_page = repo
            .list_admin_codex_accounts_page(llm_access_core::store::AdminPageRequest {
                limit: 2,
                offset: 0,
            })
            .await
            .expect("list default codex accounts page");
        assert_eq!(default_page.total, 3);
        assert!(default_page.has_more);
        assert_eq!(
            default_page
                .accounts
                .iter()
                .map(|account| account.name.as_str())
                .collect::<Vec<_>>(),
            ["codex-new", "codex-mid"]
        );
        assert_eq!(
            default_page.accounts[0]
                .default_environment
                .as_ref()
                .map(|environment| environment.cwd.as_str()),
            Some("/workspace/ws-new")
        );

        let primary_sorted = repo
            .list_admin_codex_accounts_filtered_page(
                &AdminCodexAccountPageQuery {
                    sort: AdminCodexAccountSortMode::PrimaryAsc,
                    ..AdminCodexAccountPageQuery::default()
                },
                llm_access_core::store::AdminPageRequest {
                    limit: 2,
                    offset: 0,
                },
            )
            .await
            .expect("list codex accounts sorted by primary remaining");
        assert_eq!(primary_sorted.total, 3);
        assert!(primary_sorted.has_more);
        assert_eq!(
            primary_sorted
                .accounts
                .iter()
                .map(|account| account.name.as_str())
                .collect::<Vec<_>>(),
            ["codex-old", "codex-mid"]
        );
        assert_eq!(primary_sorted.accounts[0].plan_type.as_deref(), Some("Plus"));
        assert_eq!(primary_sorted.accounts[0].primary_remaining_percent, Some(20.0));

        let unhealthy_only = repo
            .list_admin_codex_accounts_filtered_page(
                &AdminCodexAccountPageQuery {
                    unhealthy_only: true,
                    ..AdminCodexAccountPageQuery::default()
                },
                llm_access_core::store::AdminPageRequest {
                    limit: 8,
                    offset: 0,
                },
            )
            .await
            .expect("list unhealthy codex accounts");
        assert_eq!(unhealthy_only.total, 2);
        assert_eq!(
            unhealthy_only
                .accounts
                .iter()
                .map(|account| account.name.as_str())
                .collect::<Vec<_>>(),
            ["codex-mid", "codex-old"]
        );

        let searched = repo
            .list_admin_codex_accounts_filtered_page(
                &AdminCodexAccountPageQuery {
                    search: Some("plus".to_string()),
                    ..AdminCodexAccountPageQuery::default()
                },
                llm_access_core::store::AdminPageRequest {
                    limit: 8,
                    offset: 0,
                },
            )
            .await
            .expect("search codex accounts by plan type");
        assert_eq!(searched.total, 1);
        assert_eq!(searched.accounts[0].name, "codex-old");
    }
}
