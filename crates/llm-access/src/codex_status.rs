//! Codex public rate-limit status refresh integration for standalone
//! `llm-access`.

use std::{collections::BTreeMap, fmt, sync::Arc, time::Duration};

use anyhow::Context;
use async_trait::async_trait;
use chrono::DateTime;
use futures_util::StreamExt;
use llm_access_core::store::{
    is_terminal_codex_auth_error, AdminCodexAccount, AdminCodexAccountStore, AdminConfigStore,
    AdminRuntimeConfig, CodexCredits, CodexPublicAccountStatus, CodexRateLimitBucket,
    CodexRateLimitStatus, CodexRateLimitWindow, CodexResetCreditStore, CodexStatusRefreshTarget,
    ProviderCodexRoute, ProviderRouteStore, PublicStatusStore, KEY_STATUS_ACTIVE,
};
use rand::Rng;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use crate::{
    codex_refresh,
    codex_reset_credit::{
        self, ResetCreditAccountBinding, ResetCreditAuditContext, ResetCreditConsumeRequest,
        ResetCreditUpstream,
    },
    provider,
    refresh_scheduler::{RefreshTask, RefreshTaskProvider},
    runtime::LlmAccessRuntime,
};

const RESET_CREDIT_HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(20);
const RESET_CREDIT_UPSTREAM_OPERATION_TIMEOUT: Duration = Duration::from_secs(120);
const RESET_CREDIT_CONSUME_BODY_MAX_BYTES: usize = 16 * 1024;
const RESET_CREDIT_DETAILS_BODY_MAX_BYTES: usize = 256 * 1024;
const RESET_CREDIT_DETAILS_MAX_CREDITS: usize = 128;
const RESET_CREDIT_DETAILS_ID_MAX_BYTES: usize = 256;
const RESET_CREDIT_DETAILS_RESET_TYPE_MAX_BYTES: usize = 128;
const RESET_CREDIT_DETAILS_STATUS_MAX_BYTES: usize = 128;
const RESET_CREDIT_DETAILS_TIMESTAMP_MAX_BYTES: usize = 128;
const RESET_CREDIT_DETAILS_TITLE_MAX_BYTES: usize = 512;
const RESET_CREDIT_DETAILS_DESCRIPTION_MAX_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, Deserialize)]
struct UsageStatusPayload {
    #[serde(default)]
    plan_type: Option<String>,
    #[serde(default)]
    rate_limit: Option<UsageRateLimitDetails>,
    #[serde(default)]
    additional_rate_limits: Option<Vec<UsageAdditionalRateLimit>>,
    #[serde(default)]
    credits: Option<UsageCreditsDetails>,
    #[serde(default)]
    rate_limit_reset_credits: Option<UsageResetCreditsSummary>,
}

#[derive(Debug, Clone, Deserialize)]
struct UsageResetCreditsSummary {
    available_count: i64,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct RateLimitResetCreditsDetails {
    pub(crate) credits: Vec<RateLimitResetCreditDetails>,
    pub(crate) available_count: i64,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct RateLimitResetCreditDetails {
    pub(crate) id: String,
    pub(crate) reset_type: String,
    pub(crate) status: String,
    pub(crate) granted_at: String,
    pub(crate) expires_at: Option<String>,
    pub(crate) title: Option<String>,
    pub(crate) description: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResetCreditUpstreamFailureKind {
    Retryable,
    Permanent,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResetCreditUpstreamFailure {
    pub(crate) kind: ResetCreditUpstreamFailureKind,
    pub(crate) upstream_request_id: Option<String>,
    pub(crate) audit_code: String,
    pub(crate) sanitized_error: String,
}

impl fmt::Display for ResetCreditUpstreamFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.sanitized_error)
    }
}

impl std::error::Error for ResetCreditUpstreamFailure {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResetCreditDetailsResult {
    pub(crate) details: RateLimitResetCreditsDetails,
    pub(crate) upstream_request_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResetCreditConsumeUpstreamResult {
    pub(crate) code: String,
    pub(crate) windows_reset: i64,
    pub(crate) upstream_request_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct UsageRateLimitDetails {
    #[serde(default)]
    allowed: Option<bool>,
    #[serde(default)]
    primary_window: Option<UsageRateLimitWindow>,
    #[serde(default)]
    secondary_window: Option<UsageRateLimitWindow>,
}

#[derive(Debug, Clone, Deserialize)]
struct UsageAdditionalRateLimit {
    #[serde(default)]
    normal_model_slug: Option<String>,
    #[serde(default)]
    metered_feature: Option<String>,
    #[serde(default)]
    limit_name: Option<String>,
    #[serde(default)]
    rate_limit: Option<UsageRateLimitDetails>,
}

#[derive(Debug, Clone, Deserialize)]
struct UsageRateLimitWindow {
    used_percent: f64,
    #[serde(default)]
    limit_window_seconds: Option<i64>,
    #[serde(default)]
    reset_at: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
struct UsageCreditsDetails {
    #[serde(default)]
    has_credits: bool,
    #[serde(default)]
    unlimited: bool,
    #[serde(default)]
    balance: Option<UsageBalanceValue>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
enum UsageBalanceValue {
    String(String),
    Number(f64),
    Integer(i64),
}

#[derive(Debug, Clone, Deserialize)]
struct ConsumeRateLimitResetCreditPayload {
    code: ConsumeRateLimitResetCreditCode,
    #[serde(default)]
    windows_reset: i64,
}

#[derive(Debug, Serialize)]
struct ConsumeRateLimitResetCreditRequest<'a> {
    redeem_request_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    credit_id: Option<&'a str>,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ConsumeRateLimitResetCreditCode {
    Reset,
    NothingToReset,
    NoCredit,
    AlreadyRedeemed,
    #[serde(other)]
    Unknown,
}

impl ConsumeRateLimitResetCreditCode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Reset => "reset",
            Self::NothingToReset => "nothing_to_reset",
            Self::NoCredit => "no_credit",
            Self::AlreadyRedeemed => "already_redeemed",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CodexResetCreditAccountView {
    pub account: CodexPublicAccountStatus,
    pub admin_account: AdminCodexAccount,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CodexResetCreditConsumeProblem {
    AccountNotFound { account_name: String },
    AccountNotActive { account_name: String },
    RouteMissing,
}

impl fmt::Display for CodexResetCreditConsumeProblem {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AccountNotFound {
                account_name,
            } => write!(formatter, "Codex account `{account_name}` not found"),
            Self::AccountNotActive {
                account_name,
            } => write!(formatter, "Codex account `{account_name}` is not active"),
            Self::RouteMissing => write!(formatter, "active Codex route is not configured"),
        }
    }
}

impl std::error::Error for CodexResetCreditConsumeProblem {}

trait CodexStatusAccount {
    fn name(&self) -> &str;
    fn status(&self) -> &str;
    fn plan_type(&self) -> Option<&str> {
        None
    }
    fn primary_remaining_percent(&self) -> Option<f64> {
        None
    }
    fn secondary_remaining_percent(&self) -> Option<f64> {
        None
    }
    fn rate_limit_reset_credits_available(&self) -> Option<i64> {
        None
    }
    fn last_usage_success_at(&self) -> Option<i64> {
        None
    }
    fn usage_error_message(&self) -> Option<&str> {
        None
    }
}

impl CodexStatusAccount for AdminCodexAccount {
    fn name(&self) -> &str {
        &self.name
    }

    fn status(&self) -> &str {
        &self.status
    }

    fn plan_type(&self) -> Option<&str> {
        self.plan_type.as_deref()
    }

    fn primary_remaining_percent(&self) -> Option<f64> {
        self.primary_remaining_percent
    }

    fn secondary_remaining_percent(&self) -> Option<f64> {
        self.secondary_remaining_percent
    }

    fn rate_limit_reset_credits_available(&self) -> Option<i64> {
        self.rate_limit_reset_credits_available
    }

    fn last_usage_success_at(&self) -> Option<i64> {
        self.last_usage_success_at
    }

    fn usage_error_message(&self) -> Option<&str> {
        self.usage_error_message.as_deref()
    }
}

impl CodexStatusAccount for CodexStatusRefreshTarget {
    fn name(&self) -> &str {
        &self.name
    }

    fn status(&self) -> &str {
        &self.status
    }
}

// Every writer merges a whole persisted snapshot, including manual admin
// refreshes.
static CODEX_STATUS_SNAPSHOT_LOCK: Mutex<()> = Mutex::const_new(());

pub(crate) fn refresh_provider(runtime: &LlmAccessRuntime) -> Arc<dyn RefreshTaskProvider> {
    Arc::new(CodexStatusRefreshProvider {
        config_store: runtime.admin_config_store(),
        account_store: runtime.admin_codex_account_store(),
        route_store: runtime.provider_route_store(),
        status_store: runtime.public_status_store(),
        reset_credit_store: runtime.codex_reset_credit_store(),
        snapshot_lock: &CODEX_STATUS_SNAPSHOT_LOCK,
    })
}

struct CodexStatusRefreshProvider {
    config_store: Arc<dyn AdminConfigStore>,
    account_store: Arc<dyn AdminCodexAccountStore>,
    route_store: Arc<dyn ProviderRouteStore>,
    status_store: Arc<dyn PublicStatusStore>,
    reset_credit_store: Arc<dyn CodexResetCreditStore>,
    // Network refreshes run in parallel through the shared scheduler, but the
    // public status document is a whole-snapshot write. Serialize the read /
    // merge / save section so one worker cannot overwrite another account's
    // freshly persisted buckets.
    snapshot_lock: &'static Mutex<()>,
}

#[derive(Clone)]
struct CodexRefreshTaskPayload {
    account: CodexStatusRefreshTarget,
}

#[async_trait]
impl RefreshTaskProvider for CodexStatusRefreshProvider {
    fn name(&self) -> &'static str {
        "codex"
    }

    async fn list_tasks(&self) -> anyhow::Result<Vec<RefreshTask>> {
        let snapshot_guard = self.snapshot_lock.lock().await;
        let latest_status = Some(
            self.status_store
                .codex_rate_limit_status()
                .await
                .context("read Codex snapshot for reconciliation")?,
        );
        let accounts = prioritize_codex_refresh_targets(
            self.account_store
                .list_codex_status_refresh_targets()
                .await
                .context("list Codex status refresh targets")?,
            latest_status.as_ref(),
        );
        if !codex_inventory_matches_status(&accounts, latest_status.as_ref()) {
            let config = self
                .config_store
                .get_admin_runtime_config()
                .await
                .context("load Codex status refresh config for inventory reconciliation")?;
            let source_url = compute_usage_url(&provider::codex_upstream_base_url());
            let reconciled = build_status_snapshot(
                seed_full_refresh_statuses(&accounts, latest_status),
                &source_url,
                config.codex_status_refresh_max_interval_seconds,
            );
            self.status_store
                .save_codex_rate_limit_status(reconciled)
                .await
                .context("reconcile Codex public status inventory")?;
        }
        drop(snapshot_guard);
        tracing::debug!(account_count = accounts.len(), "listed Codex refresh targets");
        Ok(accounts
            .into_iter()
            .filter(|account| account.status == KEY_STATUS_ACTIVE)
            .map(|account| {
                RefreshTask::with_payload(
                    self.name(),
                    account.name.clone(),
                    CodexRefreshTaskPayload {
                        account,
                    },
                )
            })
            .collect())
    }

    async fn refresh_task(&self, task: &RefreshTask) -> anyhow::Result<()> {
        let payload = task
            .payload::<CodexRefreshTaskPayload>()
            .context("Codex refresh task payload missing account target")?;
        let account = &payload.account;
        tracing::debug!(account_name = %account.name(), "refreshing Codex account status");
        let config = self
            .config_store
            .get_admin_runtime_config()
            .await
            .context("load Codex status refresh config")?;
        let next = refresh_account_status(account, self.route_store.as_ref(), &config, false).await;
        let auto_reset_status = match &next {
            AccountStatusRefresh::Ready {
                account: refreshed_account, ..
            } if auto_reset_rate_limit_required(
                account.auto_reset_rate_limit_enabled,
                account.auto_reset_rate_limit_threshold_percent,
                refreshed_account,
            ) =>
            {
                Some(refreshed_account.clone())
            },
            _ => None,
        };
        let source_url = compute_usage_url(&provider::codex_upstream_base_url());
        let snapshot_guard = self.snapshot_lock.lock().await;
        let latest_snapshot = Some(
            self.status_store
                .codex_rate_limit_status()
                .await
                .context("read Codex snapshot before refresh merge")?,
        );
        let inventory = self
            .account_store
            .list_codex_status_refresh_targets()
            .await
            .context("reload Codex inventory before persisting refresh")?;
        let refreshed = next;
        self.status_store
            .save_codex_rate_limit_status(merge_account_status_refresh(
                &inventory,
                latest_snapshot,
                account.name(),
                refreshed,
                &source_url,
                config.codex_status_refresh_max_interval_seconds,
            ))
            .await
            .context("persist Codex public status snapshot")?;
        drop(snapshot_guard);
        if let Some(refreshed_account) = auto_reset_status {
            if let Err(error) = self
                .auto_reset_rate_limit(account, &refreshed_account)
                .await
            {
                tracing::warn!(
                    account_name = %account.name,
                    error = %error,
                    "automatic Codex reset-credit use failed",
                );
            }
        }
        Ok(())
    }

    async fn next_delay(&self, _task: &RefreshTask) -> anyhow::Result<Duration> {
        let config = self
            .config_store
            .get_admin_runtime_config()
            .await
            .context("load Codex status refresh config")?;
        Ok(next_codex_refresh_delay(&config))
    }
}

impl CodexStatusRefreshProvider {
    async fn auto_reset_rate_limit(
        &self,
        target: &CodexStatusRefreshTarget,
        status: &CodexPublicAccountStatus,
    ) -> anyhow::Result<()> {
        let upstream = PreparedCodexResetCreditUpstream::prepare(
            &self.config_store,
            &self.account_store,
            &self.route_store,
            &self.status_store,
            &target.name,
        )
        .await?;
        if !auto_reset_rate_limit_required(
            upstream.account.auto_reset_rate_limit_enabled,
            upstream.account.auto_reset_rate_limit_threshold_percent,
            status,
        ) {
            return Ok(());
        }
        let details = upstream
            .details()
            .await
            .map_err(anyhow::Error::new)
            .context("list automatic Codex reset-credit candidates")?;
        let Some(credit) = soonest_expiring_available_reset_credit(&details, now_ms()) else {
            tracing::debug!(
                account_name = %target.name,
                "automatic Codex reset skipped because no available credit has a future expiry",
            );
            return Ok(());
        };
        let credit_id = credit.id.clone();
        let request = ResetCreditConsumeRequest::new(
            automatic_reset_credit_idempotency_key(&target.name, &credit_id),
            Some(credit_id.clone()),
        )
        .map_err(anyhow::Error::msg)?;
        let binding = upstream.binding();
        let result = codex_reset_credit::consume_reset_credit(
            self.reset_credit_store.as_ref(),
            &upstream,
            &binding,
            &request,
            &ResetCreditAuditContext {
                actor_fingerprint: "system:codex-auto-reset".to_string(),
                client_ip: None,
                request_id: None,
                trace_id: None,
            },
        )
        .await
        .map_err(|error| anyhow::anyhow!("consume automatic Codex reset credit: {error:?}"))?;
        tracing::info!(
            account_name = %target.name,
            credit_id = %credit_id,
            code = %result.code,
            windows_reset = result.windows_reset,
            replayed = result.replayed,
            "automatic Codex reset credit completed",
        );
        Ok(())
    }
}

fn auto_reset_rate_limit_required(
    enabled: bool,
    threshold_percent: u64,
    status: &CodexPublicAccountStatus,
) -> bool {
    if !enabled
        || !(1..=llm_access_core::store::MAX_CODEX_AUTO_RESET_RATE_LIMIT_THRESHOLD_PERCENT)
            .contains(&threshold_percent)
        || status.rate_limit_reset_credits_available.unwrap_or(0) <= 0
    {
        return false;
    }
    let threshold = threshold_percent as f64;
    [status.primary_remaining_percent, status.secondary_remaining_percent]
        .into_iter()
        .flatten()
        .any(|remaining| remaining < threshold)
}

fn soonest_expiring_available_reset_credit(
    details: &RateLimitResetCreditsDetails,
    now_ms: i64,
) -> Option<&RateLimitResetCreditDetails> {
    if details.available_count <= 0 {
        return None;
    }
    details
        .credits
        .iter()
        .filter(|credit| credit.status.eq_ignore_ascii_case("available"))
        .filter_map(|credit| {
            let expires_at_ms = credit
                .expires_at
                .as_deref()
                .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.timestamp_millis())?;
            (expires_at_ms > now_ms).then_some((credit, expires_at_ms))
        })
        .min_by(|(left_credit, left_expiry), (right_credit, right_expiry)| {
            left_expiry
                .cmp(right_expiry)
                .then_with(|| left_credit.id.cmp(&right_credit.id))
        })
        .map(|(credit, _)| credit)
}

fn automatic_reset_credit_idempotency_key(account_name: &str, credit_id: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(account_name.as_bytes());
    hasher.update([0]);
    hasher.update(credit_id.as_bytes());
    format!("codex-auto-reset-v1-{:x}", hasher.finalize())
}

fn codex_inventory_matches_status(
    accounts: &[CodexStatusRefreshTarget],
    status: Option<&CodexRateLimitStatus>,
) -> bool {
    let Some(status) = status else {
        return accounts.is_empty();
    };
    if accounts.len() != status.accounts.len() {
        return false;
    }
    let status_by_name = status
        .accounts
        .iter()
        .map(|account| (account.name.as_str(), account.status.as_str()))
        .collect::<BTreeMap<_, _>>();
    accounts.iter().all(|account| {
        status_by_name
            .get(account.name.as_str())
            .is_some_and(|status| *status == account.status)
    })
}

fn prioritize_codex_refresh_targets(
    mut accounts: Vec<CodexStatusRefreshTarget>,
    existing: Option<&CodexRateLimitStatus>,
) -> Vec<CodexStatusRefreshTarget> {
    let status_by_name = existing
        .map(|status| {
            status
                .accounts
                .iter()
                .cloned()
                .map(|account| (account.name.clone(), account))
                .collect::<BTreeMap<_, _>>()
        })
        .unwrap_or_default();
    accounts.sort_by(|left, right| {
        let left_status = status_by_name.get(&left.name);
        let right_status = status_by_name.get(&right.name);
        let left_success = left_status.and_then(|account| account.last_usage_success_at);
        let right_success = right_status.and_then(|account| account.last_usage_success_at);
        let left_checked = left_status.and_then(|account| account.last_usage_checked_at);
        let right_checked = right_status.and_then(|account| account.last_usage_checked_at);
        left_success
            .is_some()
            .cmp(&right_success.is_some())
            .then_with(|| {
                left_success
                    .unwrap_or(i64::MIN)
                    .cmp(&right_success.unwrap_or(i64::MIN))
            })
            .then_with(|| {
                left_checked
                    .unwrap_or(i64::MIN)
                    .cmp(&right_checked.unwrap_or(i64::MIN))
            })
            .then_with(|| left.name.cmp(&right.name))
    });
    accounts
}

pub(crate) async fn refresh_single_codex_account_status(
    config_store: &Arc<dyn AdminConfigStore>,
    account_store: &Arc<dyn AdminCodexAccountStore>,
    route_store: &Arc<dyn ProviderRouteStore>,
    status_store: &Arc<dyn PublicStatusStore>,
    account_name: &str,
) -> anyhow::Result<CodexPublicAccountStatus> {
    refresh_single_codex_account_status_with_mode(
        config_store,
        account_store,
        route_store,
        status_store,
        account_name,
        false,
    )
    .await
}

pub(crate) async fn refresh_single_codex_account_usage_only(
    config_store: &Arc<dyn AdminConfigStore>,
    account_store: &Arc<dyn AdminCodexAccountStore>,
    route_store: &Arc<dyn ProviderRouteStore>,
    status_store: &Arc<dyn PublicStatusStore>,
    account_name: &str,
) -> anyhow::Result<CodexPublicAccountStatus> {
    let config = config_store
        .get_admin_runtime_config()
        .await
        .context("load Codex status refresh config")?;

    let account = account_store
        .get_admin_codex_account(account_name)
        .await
        .context("load Codex account for status refresh")?
        .ok_or_else(|| anyhow::anyhow!("Codex account `{account_name}` not found"))?;
    let source_url = compute_usage_url(&provider::codex_upstream_base_url());
    let refreshed = refresh_account_status_with_current_access_token_only(
        &account,
        account_store.as_ref(),
        route_store.as_ref(),
        &config,
    )
    .await;
    let _snapshot_guard = CODEX_STATUS_SNAPSHOT_LOCK.lock().await;
    let refresh_targets = account_store
        .list_codex_status_refresh_targets()
        .await
        .context("list Codex status refresh targets")?;
    let snapshot = merge_account_status_refresh(
        &refresh_targets,
        Some(
            status_store
                .codex_rate_limit_status()
                .await
                .context("read Codex snapshot before manual refresh merge")?,
        ),
        account_name,
        refreshed.clone(),
        &source_url,
        config.codex_status_refresh_max_interval_seconds,
    );
    status_store
        .save_codex_rate_limit_status(snapshot)
        .await
        .context("persist manual Codex usage-only public status refresh")?;
    match refreshed {
        AccountStatusRefresh::Ready {
            account, ..
        }
        | AccountStatusRefresh::Skipped {
            account,
        } => Ok(account),
        AccountStatusRefresh::Error {
            account,
        } => anyhow::bail!(
            "{}",
            account
                .usage_error_message
                .unwrap_or_else(|| "Codex usage refresh failed".to_string())
        ),
    }
}

pub(crate) struct PreparedCodexResetCreditUpstream {
    config: AdminRuntimeConfig,
    account: AdminCodexAccount,
    route: ProviderCodexRoute,
    account_store: Arc<dyn AdminCodexAccountStore>,
    route_store: Arc<dyn ProviderRouteStore>,
    status_store: Arc<dyn PublicStatusStore>,
}

impl PreparedCodexResetCreditUpstream {
    pub(crate) async fn prepare(
        config_store: &Arc<dyn AdminConfigStore>,
        account_store: &Arc<dyn AdminCodexAccountStore>,
        route_store: &Arc<dyn ProviderRouteStore>,
        status_store: &Arc<dyn PublicStatusStore>,
        account_name: &str,
    ) -> anyhow::Result<Self> {
        let config = config_store
            .get_admin_runtime_config()
            .await
            .context("load Codex reset-credit config")?;
        let account = account_store
            .get_admin_codex_account(account_name)
            .await
            .context("load Codex account for reset-credit action")?
            .ok_or_else(|| CodexResetCreditConsumeProblem::AccountNotFound {
                account_name: account_name.to_string(),
            })?;
        if account.status != KEY_STATUS_ACTIVE {
            return Err(CodexResetCreditConsumeProblem::AccountNotActive {
                account_name: account_name.to_string(),
            }
            .into());
        }
        let route = account_store
            .resolve_admin_codex_account_route(account_name)
            .await
            .context("resolve Codex route for reset-credit action")?
            .ok_or(CodexResetCreditConsumeProblem::RouteMissing)?;
        Ok(Self {
            config,
            account,
            route,
            account_store: Arc::clone(account_store),
            route_store: Arc::clone(route_store),
            status_store: Arc::clone(status_store),
        })
    }

    pub(crate) fn binding(&self) -> ResetCreditAccountBinding {
        ResetCreditAccountBinding {
            account_name: self.account.name.clone(),
            account_id: self.account.account_id.clone(),
        }
    }

    pub(crate) async fn details(
        &self,
    ) -> Result<RateLimitResetCreditsDetails, ResetCreditUpstreamFailure> {
        list_route_reset_credit_details(&self.route, self.route_store.as_ref(), &self.config)
            .await
            .map(|result| result.details)
    }

    pub(crate) async fn account_view(&self) -> CodexResetCreditAccountView {
        let cached = self.status_store.codex_rate_limit_status().await.ok();
        let account = account_status_from_refresh(&previous_account_status_from_snapshot(
            &self.account,
            cached,
        ));
        CodexResetCreditAccountView {
            account,
            admin_account: self.account.clone(),
        }
    }

    async fn refresh_usage(&self) -> anyhow::Result<()> {
        let source_url = compute_usage_url(&provider::codex_upstream_base_url());
        let refreshed =
            refresh_account_status(&self.account, self.route_store.as_ref(), &self.config, false)
                .await;
        if let AccountStatusRefresh::Error {
            account,
        } = &refreshed
        {
            tracing::warn!(
                account_name = %account.name,
                error = %account
                    .usage_error_message
                    .as_deref()
                    .unwrap_or("unknown Codex usage refresh error"),
                "Codex usage refresh failed after reset-credit consume",
            );
        }
        let _snapshot_guard = CODEX_STATUS_SNAPSHOT_LOCK.lock().await;
        let refresh_targets = self
            .account_store
            .list_codex_status_refresh_targets()
            .await
            .context("list Codex status refresh targets after reset-credit consume")?;
        let snapshot = merge_account_status_refresh(
            &refresh_targets,
            Some(
                self.status_store
                    .codex_rate_limit_status()
                    .await
                    .context("read Codex snapshot before manual refresh merge")?,
            ),
            &self.account.name,
            refreshed,
            &source_url,
            self.config.codex_status_refresh_max_interval_seconds,
        );
        self.status_store
            .save_codex_rate_limit_status(snapshot)
            .await
            .context("persist post-reset Codex public status refresh")
    }
}

#[async_trait]
impl ResetCreditUpstream for PreparedCodexResetCreditUpstream {
    async fn consume(
        &self,
        idempotency_key: &str,
        credit_id: Option<&str>,
    ) -> Result<ResetCreditConsumeUpstreamResult, ResetCreditUpstreamFailure> {
        consume_route_reset_credit_with_binding(
            &self.route,
            self.route_store.as_ref(),
            &self.config,
            idempotency_key,
            credit_id,
        )
        .await
    }

    async fn refresh_usage_after_success(&self) -> anyhow::Result<()> {
        self.refresh_usage().await
    }
}

pub(crate) async fn prime_single_codex_account_status(
    config_store: &Arc<dyn AdminConfigStore>,
    account_store: &Arc<dyn AdminCodexAccountStore>,
    route_store: &Arc<dyn ProviderRouteStore>,
    status_store: &Arc<dyn PublicStatusStore>,
    account_name: &str,
) -> anyhow::Result<CodexPublicAccountStatus> {
    refresh_single_codex_account_status_with_mode(
        config_store,
        account_store,
        route_store,
        status_store,
        account_name,
        false,
    )
    .await
}

async fn refresh_single_codex_account_status_with_mode(
    config_store: &Arc<dyn AdminConfigStore>,
    account_store: &Arc<dyn AdminCodexAccountStore>,
    route_store: &Arc<dyn ProviderRouteStore>,
    status_store: &Arc<dyn PublicStatusStore>,
    account_name: &str,
    force_refresh: bool,
) -> anyhow::Result<CodexPublicAccountStatus> {
    let config = config_store
        .get_admin_runtime_config()
        .await
        .context("load Codex status refresh config")?;

    let account = account_store
        .get_admin_codex_account(account_name)
        .await
        .context("load Codex account for status refresh")?
        .ok_or_else(|| anyhow::anyhow!("Codex account `{account_name}` not found"))?;
    let source_url = compute_usage_url(&provider::codex_upstream_base_url());
    let refreshed =
        refresh_account_status(&account, route_store.as_ref(), &config, force_refresh).await;
    let _snapshot_guard = CODEX_STATUS_SNAPSHOT_LOCK.lock().await;
    let refresh_targets = account_store
        .list_codex_status_refresh_targets()
        .await
        .context("list Codex status refresh targets")?;
    let snapshot = merge_account_status_refresh(
        &refresh_targets,
        Some(
            status_store
                .codex_rate_limit_status()
                .await
                .context("read Codex snapshot before manual refresh merge")?,
        ),
        account_name,
        refreshed.clone(),
        &source_url,
        config.codex_status_refresh_max_interval_seconds,
    );
    status_store
        .save_codex_rate_limit_status(snapshot)
        .await
        .context("persist manual Codex public status refresh")?;
    match refreshed {
        AccountStatusRefresh::Ready {
            account, ..
        }
        | AccountStatusRefresh::Skipped {
            account,
        } => Ok(account),
        AccountStatusRefresh::Error {
            account,
        } => anyhow::bail!(
            "{}",
            account
                .usage_error_message
                .unwrap_or_else(|| "Codex usage refresh failed".to_string())
        ),
    }
}

fn seed_full_refresh_statuses<A: CodexStatusAccount>(
    accounts: &[A],
    existing: Option<CodexRateLimitStatus>,
) -> Vec<AccountStatusRefresh> {
    let Some(existing) = existing else {
        return accounts.iter().map(initial_account_status).collect();
    };
    let mut existing_accounts = existing
        .accounts
        .into_iter()
        .map(|account| (account.name.clone(), account))
        .collect::<BTreeMap<_, _>>();
    let mut existing_buckets = existing
        .buckets
        .into_iter()
        .filter_map(|bucket| bucket.account_name.clone().map(|name| (name, bucket)))
        .fold(
            BTreeMap::<String, Vec<CodexRateLimitBucket>>::new(),
            |mut grouped, (name, bucket)| {
                grouped.entry(name).or_default().push(bucket);
                grouped
            },
        );

    accounts
        .iter()
        .map(|account| {
            let Some(mut public_account) = existing_accounts.remove(account.name()) else {
                return initial_account_status(account);
            };
            public_account.status = account.status().to_string();
            let buckets = existing_buckets.remove(account.name()).unwrap_or_default();
            if !buckets.is_empty() || public_account.last_usage_success_at.is_some() {
                AccountStatusRefresh::Ready {
                    account: public_account,
                    buckets,
                }
            } else if public_account.usage_error_message.is_some() {
                AccountStatusRefresh::Error {
                    account: public_account,
                }
            } else {
                AccountStatusRefresh::Skipped {
                    account: public_account,
                }
            }
        })
        .collect()
}

fn previous_account_status_from_snapshot<A: CodexStatusAccount>(
    account: &A,
    existing: Option<CodexRateLimitStatus>,
) -> AccountStatusRefresh {
    seed_full_refresh_statuses(std::slice::from_ref(account), existing)
        .into_iter()
        .next()
        .unwrap_or_else(|| initial_account_status(account))
}

#[cfg(test)]
fn account_status_refresh_from_cached_snapshot<A: CodexStatusAccount>(
    account: &A,
    existing_accounts: &mut BTreeMap<String, CodexPublicAccountStatus>,
    existing_buckets: &mut BTreeMap<String, Vec<CodexRateLimitBucket>>,
) -> Option<AccountStatusRefresh> {
    if account.status() != KEY_STATUS_ACTIVE {
        return None;
    }
    let public_account = existing_accounts.remove(account.name())?;
    if public_account.status != account.status() {
        return None;
    }
    let buckets = existing_buckets.remove(account.name()).unwrap_or_default();
    if !buckets.is_empty() || public_account.last_usage_success_at.is_some() {
        Some(AccountStatusRefresh::Ready {
            account: public_account,
            buckets,
        })
    } else if public_account.usage_error_message.is_some() {
        Some(AccountStatusRefresh::Error {
            account: public_account,
        })
    } else {
        Some(AccountStatusRefresh::Skipped {
            account: public_account,
        })
    }
}

#[cfg(test)]
fn rebase_unprocessed_refresh_statuses<A: CodexStatusAccount>(
    accounts: &[A],
    mut refreshed: Vec<AccountStatusRefresh>,
    latest: Option<CodexRateLimitStatus>,
    processed_until: usize,
) -> Vec<AccountStatusRefresh> {
    let Some(latest) = latest else {
        return refreshed;
    };
    let mut existing_accounts = latest
        .accounts
        .into_iter()
        .map(|account| (account.name.clone(), account))
        .collect::<BTreeMap<_, _>>();
    let mut existing_buckets = latest
        .buckets
        .into_iter()
        .filter_map(|bucket| bucket.account_name.clone().map(|name| (name, bucket)))
        .fold(
            BTreeMap::<String, Vec<CodexRateLimitBucket>>::new(),
            |mut grouped, (name, bucket)| {
                grouped.entry(name).or_default().push(bucket);
                grouped
            },
        );
    for (index, account) in accounts.iter().enumerate().skip(processed_until) {
        if let Some(rebased) = account_status_refresh_from_cached_snapshot(
            account,
            &mut existing_accounts,
            &mut existing_buckets,
        ) {
            refreshed[index] = rebased;
        }
    }
    refreshed
}

fn initial_account_status<A: CodexStatusAccount>(account: &A) -> AccountStatusRefresh {
    if account.status() == KEY_STATUS_ACTIVE {
        AccountStatusRefresh::Error {
            account: account_error_status(
                account,
                now_ms(),
                "usage refresh pending for standalone llm-access",
            ),
        }
    } else {
        AccountStatusRefresh::Skipped {
            account: CodexPublicAccountStatus {
                name: account.name().to_string(),
                status: account.status().to_string(),
                plan_type: account.plan_type().map(str::to_string),
                primary_remaining_percent: account.primary_remaining_percent(),
                secondary_remaining_percent: account.secondary_remaining_percent(),
                rate_limit_reset_credits_available: account.rate_limit_reset_credits_available(),
                last_usage_checked_at: None,
                last_usage_success_at: account.last_usage_success_at(),
                usage_error_message: account.usage_error_message().map(str::to_string),
            },
        }
    }
}

async fn refresh_account_status<A: CodexStatusAccount>(
    account: &A,
    route_store: &dyn ProviderRouteStore,
    config: &AdminRuntimeConfig,
    force_refresh: bool,
) -> AccountStatusRefresh {
    let now = now_ms();
    if account.status() != KEY_STATUS_ACTIVE {
        return AccountStatusRefresh::Skipped {
            account: CodexPublicAccountStatus {
                name: account.name().to_string(),
                status: account.status().to_string(),
                plan_type: account.plan_type().map(str::to_string),
                primary_remaining_percent: account.primary_remaining_percent(),
                secondary_remaining_percent: account.secondary_remaining_percent(),
                rate_limit_reset_credits_available: account.rate_limit_reset_credits_available(),
                last_usage_checked_at: Some(now),
                last_usage_success_at: account.last_usage_success_at(),
                usage_error_message: account.usage_error_message().map(str::to_string),
            },
        };
    }
    let Some(route) = route_store
        .resolve_codex_account_route(account.name())
        .await
        .ok()
        .flatten()
    else {
        return AccountStatusRefresh::Error {
            account: account_error_status(account, now, "active Codex route is not configured"),
        };
    };
    match fetch_route_usage(&route, route_store, config, force_refresh).await {
        Ok(usage) => AccountStatusRefresh::Ready {
            account: account_ready_status_with_reset(
                account,
                now,
                &usage.buckets,
                usage.reset_credits_available,
            ),
            buckets: usage.buckets,
        },
        Err(err) => AccountStatusRefresh::Error {
            account: account_error_status(account, now, &format!("{err:#}")),
        },
    }
}

async fn refresh_account_status_with_current_access_token_only<A: CodexStatusAccount>(
    account: &A,
    account_store: &dyn AdminCodexAccountStore,
    route_store: &dyn ProviderRouteStore,
    config: &AdminRuntimeConfig,
) -> AccountStatusRefresh {
    let now = now_ms();
    if account.status() != KEY_STATUS_ACTIVE {
        return AccountStatusRefresh::Skipped {
            account: CodexPublicAccountStatus {
                name: account.name().to_string(),
                status: account.status().to_string(),
                plan_type: account.plan_type().map(str::to_string),
                primary_remaining_percent: account.primary_remaining_percent(),
                secondary_remaining_percent: account.secondary_remaining_percent(),
                rate_limit_reset_credits_available: account.rate_limit_reset_credits_available(),
                last_usage_checked_at: Some(now),
                last_usage_success_at: account.last_usage_success_at(),
                usage_error_message: account.usage_error_message().map(str::to_string),
            },
        };
    }
    let Some(route) = account_store
        .resolve_admin_codex_account_route(account.name())
        .await
        .ok()
        .flatten()
    else {
        return AccountStatusRefresh::Error {
            account: account_error_status(account, now, "active Codex route is not configured"),
        };
    };
    match fetch_route_usage_with_current_access_token_only(&route, route_store, config).await {
        Ok(usage) => AccountStatusRefresh::Ready {
            account: account_ready_status_with_reset(
                account,
                now,
                &usage.buckets,
                usage.reset_credits_available,
            ),
            buckets: usage.buckets,
        },
        Err(err) => AccountStatusRefresh::Error {
            account: account_error_status(account, now, &format!("{err:#}")),
        },
    }
}

fn merge_background_refresh_result(
    previous: AccountStatusRefresh,
    refreshed: AccountStatusRefresh,
) -> AccountStatusRefresh {
    match (previous, refreshed) {
        (
            AccountStatusRefresh::Ready {
                mut account,
                buckets,
            },
            AccountStatusRefresh::Error {
                account: error_account,
            },
        ) => {
            account.last_usage_checked_at = error_account.last_usage_checked_at;
            account.usage_error_message = error_account.usage_error_message.clone();
            tracing::warn!(
                account_name = %account.name,
                last_usage_success_at = account.last_usage_success_at.unwrap_or(0),
                error = %error_account
                    .usage_error_message
                    .as_deref()
                    .unwrap_or("unknown Codex usage refresh error"),
                "background Codex usage refresh failed; preserving last known good snapshot",
            );
            AccountStatusRefresh::Ready {
                account,
                buckets,
            }
        },
        (
            AccountStatusRefresh::Ready {
                mut account,
                buckets,
            },
            AccountStatusRefresh::Skipped {
                account: skipped,
            },
        ) => {
            account.status = skipped.status;
            AccountStatusRefresh::Ready {
                account,
                buckets,
            }
        },
        (_, refreshed) => refreshed,
    }
}

fn merge_account_status_refresh<A: CodexStatusAccount>(
    accounts: &[A],
    existing: Option<CodexRateLimitStatus>,
    refreshed_name: &str,
    refreshed: AccountStatusRefresh,
    source_url: &str,
    refresh_interval_seconds: u64,
) -> CodexRateLimitStatus {
    let merged = seed_full_refresh_statuses(accounts, existing)
        .into_iter()
        .zip(accounts)
        .map(|(previous, target)| {
            if target.name() != refreshed_name {
                return previous;
            }
            let mut result = merge_background_refresh_result(previous, refreshed.clone());
            match &mut result {
                AccountStatusRefresh::Ready {
                    account, ..
                }
                | AccountStatusRefresh::Error {
                    account,
                }
                | AccountStatusRefresh::Skipped {
                    account,
                } => account.status = target.status().to_string(),
            }
            result
        })
        .collect();
    build_status_snapshot(merged, source_url, refresh_interval_seconds)
}

#[cfg(test)]
fn build_background_refresh_snapshot<A: CodexStatusAccount>(
    accounts: &[A],
    refreshed: &[AccountStatusRefresh],
    existing: Option<CodexRateLimitStatus>,
    preserved_name: Option<&str>,
    source_url: &str,
    refresh_interval_seconds: u64,
) -> CodexRateLimitStatus {
    let refreshed_by_name = refreshed
        .iter()
        .cloned()
        .map(|status| (account_status_refresh_name(&status).to_string(), status))
        .collect::<BTreeMap<_, _>>();
    let merged =
        merge_background_refresh_accounts(accounts, refreshed_by_name, existing, preserved_name);
    build_status_snapshot(merged, source_url, refresh_interval_seconds)
}

#[cfg(test)]
fn merge_background_refresh_accounts<A: CodexStatusAccount>(
    accounts: &[A],
    mut refreshed_by_name: BTreeMap<String, AccountStatusRefresh>,
    existing: Option<CodexRateLimitStatus>,
    preserved_name: Option<&str>,
) -> Vec<AccountStatusRefresh> {
    let mut existing_accounts = existing
        .as_ref()
        .map(|status| {
            status
                .accounts
                .iter()
                .cloned()
                .map(|account| (account.name.clone(), account))
                .collect::<BTreeMap<_, _>>()
        })
        .unwrap_or_default();
    let mut existing_buckets = existing
        .map(|status| {
            status
                .buckets
                .into_iter()
                .filter_map(|bucket| bucket.account_name.clone().map(|name| (name, bucket)))
                .fold(
                    BTreeMap::<String, Vec<CodexRateLimitBucket>>::new(),
                    |mut grouped, (name, bucket)| {
                        grouped.entry(name).or_default().push(bucket);
                        grouped
                    },
                )
        })
        .unwrap_or_default();
    accounts
        .iter()
        .map(|account| {
            if preserved_name == Some(account.name()) {
                if let Some(status) = refreshed_by_name.remove(account.name()) {
                    return status;
                }
            }
            if let Some(status) = account_status_refresh_from_cached_snapshot(
                account,
                &mut existing_accounts,
                &mut existing_buckets,
            ) {
                return status;
            }
            refreshed_by_name
                .remove(account.name())
                .unwrap_or_else(|| initial_account_status(account))
        })
        .collect()
}

#[cfg(test)]
fn account_status_refresh_name(refresh: &AccountStatusRefresh) -> &str {
    match refresh {
        AccountStatusRefresh::Ready {
            account, ..
        }
        | AccountStatusRefresh::Error {
            account,
        }
        | AccountStatusRefresh::Skipped {
            account,
        } => &account.name,
    }
}

#[derive(Debug, Clone)]
struct MappedUsageStatus {
    buckets: Vec<CodexRateLimitBucket>,
    reset_credits_available: Option<i64>,
}

async fn fetch_route_usage(
    route: &ProviderCodexRoute,
    route_store: &dyn ProviderRouteStore,
    config: &AdminRuntimeConfig,
    force_refresh: bool,
) -> anyhow::Result<MappedUsageStatus> {
    let mut force_refresh_attempt = force_refresh;
    loop {
        let context = match codex_refresh::ensure_context_for_route(
            route,
            route_store,
            force_refresh_attempt,
        )
        .await
        {
            Ok(context) => context,
            Err(err) => {
                let refresh_error = format!("{err:#}");
                if force_refresh_attempt && is_terminal_codex_auth_error(&refresh_error) {
                    let current_context =
                        codex_refresh::current_unexpired_context_for_route(route, route_store)
                            .await?;
                    if let Some(context) = current_context {
                        match fetch_route_usage_once(route, config, &context).await? {
                            FetchRouteUsageOutcome::Ready(mut usage) => {
                                if let Err(disable_err) =
                                    codex_refresh::disable_auto_refresh_for_route(
                                        route,
                                        route_store,
                                    )
                                    .await
                                {
                                    tracing::warn!(
                                        account_name = %route.account_name,
                                        error = ?disable_err,
                                        "failed to disable Codex auto refresh after direct access-token usage fallback",
                                    );
                                }
                                for bucket in &mut usage.buckets {
                                    bucket.account_name = Some(route.account_name.clone());
                                }
                                return Ok(usage);
                            },
                            FetchRouteUsageOutcome::Unauthorized {
                                body,
                            } => {
                                tracing::warn!(
                                    account_name = %route.account_name,
                                    body,
                                    "Codex access token remained unusable after terminal refresh failure",
                                );
                                codex_refresh::disable_route_after_confirmed_terminal_auth_failure(
                                    route,
                                    route_store,
                                    format!(
                                        "{refresh_error}; Codex usage access token also returned \
                                         401 Unauthorized: {body}"
                                    ),
                                )
                                .await;
                            },
                        }
                    } else {
                        codex_refresh::disable_route_after_confirmed_terminal_auth_failure(
                            route,
                            route_store,
                            refresh_error,
                        )
                        .await;
                    }
                }
                return Err(err);
            },
        };
        match fetch_route_usage_once(route, config, &context).await? {
            FetchRouteUsageOutcome::Ready(mut usage) => {
                for bucket in &mut usage.buckets {
                    bucket.account_name = Some(route.account_name.clone());
                }
                return Ok(usage);
            },
            FetchRouteUsageOutcome::Unauthorized {
                body,
            } if !force_refresh_attempt => {
                let _ = body;
                force_refresh_attempt = true;
            },
            FetchRouteUsageOutcome::Unauthorized {
                body,
            } => {
                anyhow::bail!("Codex usage status returned 401 Unauthorized: {body}");
            },
        }
    }
}

async fn fetch_route_usage_with_current_access_token_only(
    route: &ProviderCodexRoute,
    route_store: &dyn ProviderRouteStore,
    config: &AdminRuntimeConfig,
) -> anyhow::Result<MappedUsageStatus> {
    let Some(context) = codex_refresh::current_unexpired_context_for_route(route, route_store)
        .await
        .context("load current Codex access token context")?
    else {
        anyhow::bail!("Codex current access token is missing or expired");
    };
    match fetch_route_usage_once(route, config, &context).await? {
        FetchRouteUsageOutcome::Ready(mut usage) => {
            for bucket in &mut usage.buckets {
                bucket.account_name = Some(route.account_name.clone());
            }
            Ok(usage)
        },
        FetchRouteUsageOutcome::Unauthorized {
            body,
        } => anyhow::bail!("Codex usage status returned 401 Unauthorized: {body}"),
    }
}

enum FetchRouteUsageOutcome {
    Ready(MappedUsageStatus),
    Unauthorized { body: String },
}

enum ResetCreditHttpAttempt<T> {
    Ready(T),
    Unauthorized(ResetCreditUpstreamFailure),
    Failed(ResetCreditUpstreamFailure),
}

pub(crate) async fn list_route_reset_credit_details(
    route: &ProviderCodexRoute,
    route_store: &dyn ProviderRouteStore,
    config: &AdminRuntimeConfig,
) -> Result<ResetCreditDetailsResult, ResetCreditUpstreamFailure> {
    list_route_reset_credit_details_at_base(
        route,
        route_store,
        config,
        &provider::codex_upstream_base_url(),
    )
    .await
}

async fn list_route_reset_credit_details_at_base(
    route: &ProviderCodexRoute,
    route_store: &dyn ProviderRouteStore,
    config: &AdminRuntimeConfig,
    upstream_base: &str,
) -> Result<ResetCreditDetailsResult, ResetCreditUpstreamFailure> {
    tokio::time::timeout(RESET_CREDIT_UPSTREAM_OPERATION_TIMEOUT, async {
        let mut force_refresh_attempt = false;
        loop {
            let context =
                codex_refresh::ensure_context_for_route(route, route_store, force_refresh_attempt)
                    .await
                    .map_err(|_| reset_credit_auth_failure())?;
            match list_route_reset_credit_details_once(route, config, &context, upstream_base).await
            {
                ResetCreditHttpAttempt::Ready(result) => return Ok(result),
                ResetCreditHttpAttempt::Unauthorized(_) if !force_refresh_attempt => {
                    force_refresh_attempt = true;
                },
                ResetCreditHttpAttempt::Unauthorized(error)
                | ResetCreditHttpAttempt::Failed(error) => return Err(error),
            }
        }
    })
    .await
    .unwrap_or_else(|_| Err(reset_credit_operation_timeout_failure()))
}

async fn list_route_reset_credit_details_once(
    route: &ProviderCodexRoute,
    config: &AdminRuntimeConfig,
    context: &codex_refresh::CodexCallContext,
    upstream_base: &str,
) -> ResetCreditHttpAttempt<ResetCreditDetailsResult> {
    let source_url = compute_reset_credit_details_url(upstream_base);
    let client_version = provider::resolve_codex_client_version(Some(&config.codex_client_version));
    let client = match codex_refresh::provider_client(route.proxy.as_ref()) {
        Ok(client) => client,
        Err(_) => return ResetCreditHttpAttempt::Failed(reset_credit_client_failure()),
    };
    let mut request = client
        .get(&source_url)
        .header(reqwest::header::USER_AGENT, codex_user_agent(&client_version))
        .header("version", &client_version)
        .header("x-codex-installation-id", &route.installation_id)
        .header(reqwest::header::AUTHORIZATION, format!("Bearer {}", context.access_token))
        .header(reqwest::header::ACCEPT, "application/json")
        .timeout(RESET_CREDIT_HTTP_REQUEST_TIMEOUT);
    if let Some(account_id) = context.account_id.as_deref() {
        request = request.header("ChatGPT-Account-Id", account_id);
    }
    if context.is_fedramp_account {
        request = request.header("X-OpenAI-Fedramp", "true");
    }

    let response = match request.send().await {
        Ok(response) => response,
        Err(error) => {
            return ResetCreditHttpAttempt::Failed(reset_credit_transport_failure(&error));
        },
    };
    let status = response.status();
    let upstream_request_id = reset_credit_upstream_request_id(response.headers());
    if !status.is_success() {
        let error = reset_credit_status_failure(status, upstream_request_id);
        return if status == reqwest::StatusCode::UNAUTHORIZED {
            ResetCreditHttpAttempt::Unauthorized(error)
        } else {
            ResetCreditHttpAttempt::Failed(error)
        };
    }
    let body = match read_reset_credit_response_body(
        response,
        RESET_CREDIT_DETAILS_BODY_MAX_BYTES,
        upstream_request_id.clone(),
    )
    .await
    {
        Ok(body) => body,
        Err(error) => return ResetCreditHttpAttempt::Failed(error),
    };
    match decode_reset_credit_details_response(status, upstream_request_id, &body) {
        Ok(result) => ResetCreditHttpAttempt::Ready(result),
        Err(error) => ResetCreditHttpAttempt::Failed(error),
    }
}

pub(crate) async fn consume_route_reset_credit_with_binding(
    route: &ProviderCodexRoute,
    route_store: &dyn ProviderRouteStore,
    config: &AdminRuntimeConfig,
    redeem_request_id: &str,
    credit_id: Option<&str>,
) -> Result<ResetCreditConsumeUpstreamResult, ResetCreditUpstreamFailure> {
    consume_route_reset_credit_at_base(
        route,
        route_store,
        config,
        redeem_request_id,
        credit_id,
        &provider::codex_upstream_base_url(),
    )
    .await
}

async fn consume_route_reset_credit_at_base(
    route: &ProviderCodexRoute,
    route_store: &dyn ProviderRouteStore,
    config: &AdminRuntimeConfig,
    redeem_request_id: &str,
    credit_id: Option<&str>,
    upstream_base: &str,
) -> Result<ResetCreditConsumeUpstreamResult, ResetCreditUpstreamFailure> {
    tokio::time::timeout(RESET_CREDIT_UPSTREAM_OPERATION_TIMEOUT, async {
        let mut force_refresh_attempt = false;
        loop {
            let context =
                codex_refresh::ensure_context_for_route(route, route_store, force_refresh_attempt)
                    .await
                    .map_err(|_| reset_credit_auth_failure())?;
            match consume_route_reset_credit_once_with_binding(
                route,
                config,
                &context,
                redeem_request_id,
                credit_id,
                upstream_base,
            )
            .await
            {
                ResetCreditHttpAttempt::Ready(result) => return Ok(result),
                ResetCreditHttpAttempt::Unauthorized(_) if !force_refresh_attempt => {
                    force_refresh_attempt = true;
                },
                ResetCreditHttpAttempt::Unauthorized(error)
                | ResetCreditHttpAttempt::Failed(error) => return Err(error),
            }
        }
    })
    .await
    .unwrap_or_else(|_| Err(reset_credit_operation_timeout_failure()))
}

async fn consume_route_reset_credit_once_with_binding(
    route: &ProviderCodexRoute,
    config: &AdminRuntimeConfig,
    context: &codex_refresh::CodexCallContext,
    redeem_request_id: &str,
    credit_id: Option<&str>,
    upstream_base: &str,
) -> ResetCreditHttpAttempt<ResetCreditConsumeUpstreamResult> {
    let source_url = compute_reset_credit_consume_url(upstream_base);
    let client_version = provider::resolve_codex_client_version(Some(&config.codex_client_version));
    let client = match codex_refresh::provider_client(route.proxy.as_ref()) {
        Ok(client) => client,
        Err(_) => return ResetCreditHttpAttempt::Failed(reset_credit_client_failure()),
    };
    let mut request = client
        .post(&source_url)
        .header(reqwest::header::USER_AGENT, codex_user_agent(&client_version))
        .header("version", &client_version)
        .header("x-codex-installation-id", &route.installation_id)
        .header(reqwest::header::AUTHORIZATION, format!("Bearer {}", context.access_token))
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .json(&ConsumeRateLimitResetCreditRequest {
            redeem_request_id,
            credit_id,
        })
        .timeout(RESET_CREDIT_HTTP_REQUEST_TIMEOUT);
    if let Some(account_id) = context.account_id.as_deref() {
        request = request.header("ChatGPT-Account-Id", account_id);
    }
    if context.is_fedramp_account {
        request = request.header("X-OpenAI-Fedramp", "true");
    }

    let response = match request.send().await {
        Ok(response) => response,
        Err(error) => {
            return ResetCreditHttpAttempt::Failed(reset_credit_transport_failure(&error));
        },
    };
    let status = response.status();
    let headers = response.headers().clone();
    let upstream_request_id = reset_credit_upstream_request_id(&headers);
    if !status.is_success() {
        let error = reset_credit_status_failure(status, upstream_request_id);
        return if status == reqwest::StatusCode::UNAUTHORIZED {
            ResetCreditHttpAttempt::Unauthorized(error)
        } else {
            ResetCreditHttpAttempt::Failed(error)
        };
    }
    let body = match read_reset_credit_response_body(
        response,
        RESET_CREDIT_CONSUME_BODY_MAX_BYTES,
        upstream_request_id.clone(),
    )
    .await
    {
        Ok(body) => body,
        Err(error) => return ResetCreditHttpAttempt::Failed(error),
    };
    match decode_reset_credit_consume_response(status, &headers, &body) {
        Ok(result) => ResetCreditHttpAttempt::Ready(result),
        Err(error) => ResetCreditHttpAttempt::Failed(error),
    }
}

fn decode_reset_credit_details_response(
    status: reqwest::StatusCode,
    upstream_request_id: Option<String>,
    body: &str,
) -> Result<ResetCreditDetailsResult, ResetCreditUpstreamFailure> {
    if !status.is_success() {
        return Err(reset_credit_status_failure(status, upstream_request_id));
    }
    let details = serde_json::from_str::<RateLimitResetCreditsDetails>(body)
        .map_err(|_| reset_credit_invalid_response_failure(upstream_request_id.clone()))?;
    if !valid_reset_credit_details(&details) {
        return Err(reset_credit_invalid_response_failure(upstream_request_id));
    }
    Ok(ResetCreditDetailsResult {
        details,
        upstream_request_id,
    })
}

fn decode_reset_credit_consume_response(
    status: reqwest::StatusCode,
    headers: &reqwest::header::HeaderMap,
    body: &str,
) -> Result<ResetCreditConsumeUpstreamResult, ResetCreditUpstreamFailure> {
    let upstream_request_id = reset_credit_upstream_request_id(headers);
    if !status.is_success() {
        return Err(reset_credit_status_failure(status, upstream_request_id));
    }
    let payload = serde_json::from_str::<ConsumeRateLimitResetCreditPayload>(body)
        .map_err(|_| reset_credit_invalid_response_failure(upstream_request_id.clone()))?;
    if matches!(payload.code, ConsumeRateLimitResetCreditCode::Unknown) || payload.windows_reset < 0
    {
        return Err(reset_credit_invalid_response_failure(upstream_request_id));
    }
    Ok(ResetCreditConsumeUpstreamResult {
        code: payload.code.as_str().to_string(),
        windows_reset: payload.windows_reset,
        upstream_request_id,
    })
}

fn valid_reset_credit_details(details: &RateLimitResetCreditsDetails) -> bool {
    details.available_count >= 0
        && details.credits.len() <= RESET_CREDIT_DETAILS_MAX_CREDITS
        && details.credits.iter().all(|credit| {
            valid_bounded_field(&credit.id, RESET_CREDIT_DETAILS_ID_MAX_BYTES)
                && valid_bounded_field(
                    &credit.reset_type,
                    RESET_CREDIT_DETAILS_RESET_TYPE_MAX_BYTES,
                )
                && valid_bounded_field(&credit.status, RESET_CREDIT_DETAILS_STATUS_MAX_BYTES)
                && valid_bounded_field(&credit.granted_at, RESET_CREDIT_DETAILS_TIMESTAMP_MAX_BYTES)
                && credit.expires_at.as_deref().is_none_or(|value| {
                    valid_bounded_field(value, RESET_CREDIT_DETAILS_TIMESTAMP_MAX_BYTES)
                })
                && credit.title.as_deref().is_none_or(|value| {
                    valid_bounded_field(value, RESET_CREDIT_DETAILS_TITLE_MAX_BYTES)
                })
                && credit.description.as_deref().is_none_or(|value| {
                    valid_bounded_field(value, RESET_CREDIT_DETAILS_DESCRIPTION_MAX_BYTES)
                })
        })
}

fn valid_bounded_field(value: &str, max_bytes: usize) -> bool {
    !value.trim().is_empty() && value.len() <= max_bytes
}

async fn read_reset_credit_response_body(
    response: reqwest::Response,
    max_bytes: usize,
    upstream_request_id: Option<String>,
) -> Result<String, ResetCreditUpstreamFailure> {
    if response
        .content_length()
        .is_some_and(|length| length > max_bytes as u64)
    {
        return Err(reset_credit_invalid_response_failure(upstream_request_id));
    }

    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk =
            chunk.map_err(|_| reset_credit_body_read_failure(upstream_request_id.clone()))?;
        if body.len().saturating_add(chunk.len()) > max_bytes {
            return Err(reset_credit_invalid_response_failure(upstream_request_id));
        }
        body.extend_from_slice(&chunk);
    }
    String::from_utf8(body).map_err(|_| reset_credit_invalid_response_failure(upstream_request_id))
}

fn reset_credit_failure_kind_for_status(
    status: reqwest::StatusCode,
) -> ResetCreditUpstreamFailureKind {
    if status == reqwest::StatusCode::UNAUTHORIZED
        || status == reqwest::StatusCode::REQUEST_TIMEOUT
        || status == reqwest::StatusCode::TOO_EARLY
        || status == reqwest::StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
        || !status.is_client_error()
    {
        ResetCreditUpstreamFailureKind::Retryable
    } else {
        ResetCreditUpstreamFailureKind::Permanent
    }
}

fn reset_credit_upstream_request_id(headers: &reqwest::header::HeaderMap) -> Option<String> {
    headers
        .get("x-oai-request-id")
        .or_else(|| headers.get("x-request-id"))
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .filter(|value| value.len() <= 256)
        .filter(|value| !value.chars().any(char::is_control))
        .map(str::to_string)
}

fn reset_credit_status_failure(
    status: reqwest::StatusCode,
    upstream_request_id: Option<String>,
) -> ResetCreditUpstreamFailure {
    ResetCreditUpstreamFailure {
        kind: reset_credit_failure_kind_for_status(status),
        upstream_request_id,
        audit_code: format!("upstream_http_{}", status.as_u16()),
        sanitized_error: format!("Codex reset-credit upstream returned HTTP {}", status.as_u16()),
    }
}

fn reset_credit_transport_failure(error: &reqwest::Error) -> ResetCreditUpstreamFailure {
    let (audit_code, sanitized_error) = if error.is_timeout() {
        ("upstream_timeout", "Codex reset-credit upstream timed out")
    } else {
        ("upstream_transport", "Codex reset-credit upstream request failed")
    };
    ResetCreditUpstreamFailure {
        kind: ResetCreditUpstreamFailureKind::Retryable,
        upstream_request_id: None,
        audit_code: audit_code.to_string(),
        sanitized_error: sanitized_error.to_string(),
    }
}

fn reset_credit_operation_timeout_failure() -> ResetCreditUpstreamFailure {
    ResetCreditUpstreamFailure {
        kind: ResetCreditUpstreamFailureKind::Retryable,
        upstream_request_id: None,
        audit_code: "upstream_operation_timeout".to_string(),
        sanitized_error: "Codex reset-credit upstream operation timed out".to_string(),
    }
}

fn reset_credit_auth_failure() -> ResetCreditUpstreamFailure {
    ResetCreditUpstreamFailure {
        kind: ResetCreditUpstreamFailureKind::Retryable,
        upstream_request_id: None,
        audit_code: "auth_refresh_failed".to_string(),
        sanitized_error: "Codex reset-credit authentication refresh failed".to_string(),
    }
}

fn reset_credit_client_failure() -> ResetCreditUpstreamFailure {
    ResetCreditUpstreamFailure {
        kind: ResetCreditUpstreamFailureKind::Retryable,
        upstream_request_id: None,
        audit_code: "upstream_client_failed".to_string(),
        sanitized_error: "Codex reset-credit upstream client setup failed".to_string(),
    }
}

fn reset_credit_body_read_failure(
    upstream_request_id: Option<String>,
) -> ResetCreditUpstreamFailure {
    ResetCreditUpstreamFailure {
        kind: ResetCreditUpstreamFailureKind::Retryable,
        upstream_request_id,
        audit_code: "upstream_body_read_failed".to_string(),
        sanitized_error: "Codex reset-credit upstream response could not be read".to_string(),
    }
}

fn reset_credit_invalid_response_failure(
    upstream_request_id: Option<String>,
) -> ResetCreditUpstreamFailure {
    ResetCreditUpstreamFailure {
        kind: ResetCreditUpstreamFailureKind::Retryable,
        upstream_request_id,
        audit_code: "upstream_invalid_response".to_string(),
        sanitized_error: "Codex reset-credit upstream returned an invalid response".to_string(),
    }
}

async fn fetch_route_usage_once(
    route: &ProviderCodexRoute,
    config: &AdminRuntimeConfig,
    context: &codex_refresh::CodexCallContext,
) -> anyhow::Result<FetchRouteUsageOutcome> {
    fetch_oauth_usage_once(
        context,
        route.proxy.as_ref(),
        &route.installation_id,
        &config.codex_client_version,
    )
    .await
}

async fn fetch_oauth_usage_once(
    context: &codex_refresh::CodexCallContext,
    proxy: Option<&llm_access_core::store::ProviderProxyConfig>,
    installation_id: &str,
    version: &str,
) -> anyhow::Result<FetchRouteUsageOutcome> {
    let source_url = compute_usage_url(&provider::codex_upstream_base_url());
    let client_version = provider::resolve_codex_client_version(Some(version));
    let mut request = codex_refresh::provider_client(proxy)?
        .get(&source_url)
        .header("x-openai-codex-luna-reserve", "1")
        .header(reqwest::header::USER_AGENT, codex_user_agent(&client_version))
        .header("version", &client_version)
        .header("x-codex-installation-id", installation_id)
        .header(reqwest::header::AUTHORIZATION, format!("Bearer {}", context.access_token))
        .header(reqwest::header::ACCEPT, "application/json")
        .timeout(Duration::from_secs(20));
    if let Some(account_id) = context.account_id.as_deref() {
        request = request.header("ChatGPT-Account-Id", account_id);
    }
    if context.is_fedramp_account {
        request = request.header("X-OpenAI-Fedramp", "true");
    }

    let response = request.send().await.context("request Codex usage status")?;
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    if status == reqwest::StatusCode::UNAUTHORIZED {
        return Ok(FetchRouteUsageOutcome::Unauthorized {
            body,
        });
    }
    if !status.is_success() {
        return Err(anyhow::Error::new(OAuthUsageHttpStatus(status.as_u16()))
            .context(format!("Codex usage status returned {status}: {body}")));
    }
    let payload =
        serde_json::from_str::<UsageStatusPayload>(&body).context("parse Codex usage status")?;
    Ok(FetchRouteUsageOutcome::Ready(map_rate_limit_status_payload(payload)))
}

#[derive(Debug)]
pub(crate) struct OAuthUsageHttpStatus(pub u16);

impl std::fmt::Display for OAuthUsageHttpStatus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "Codex usage returned HTTP {}", self.0)
    }
}

impl std::error::Error for OAuthUsageHttpStatus {}

pub(crate) async fn inspect_oauth_usage(
    auth_json: &str,
    proxy: Option<&llm_access_core::store::ProviderProxyConfig>,
    installation_id: &str,
    version: &str,
) -> anyhow::Result<serde_json::Value> {
    let context = codex_refresh::oauth_context(auth_json)?;
    match fetch_oauth_usage_once(&context, proxy, installation_id, version).await? {
        FetchRouteUsageOutcome::Ready(usage) => Ok(serde_json::json!({
            "buckets": usage.buckets, "reset_credits_available": usage.reset_credits_available,
        })),
        FetchRouteUsageOutcome::Unauthorized {
            ..
        } => Err(OAuthUsageHttpStatus(401).into()),
    }
}

#[derive(Clone)]
enum AccountStatusRefresh {
    Ready { account: CodexPublicAccountStatus, buckets: Vec<CodexRateLimitBucket> },
    Error { account: CodexPublicAccountStatus },
    Skipped { account: CodexPublicAccountStatus },
}

fn account_status_from_refresh(refreshed: &AccountStatusRefresh) -> CodexPublicAccountStatus {
    match refreshed {
        AccountStatusRefresh::Ready {
            account, ..
        }
        | AccountStatusRefresh::Error {
            account,
        }
        | AccountStatusRefresh::Skipped {
            account,
        } => account.clone(),
    }
}

fn build_status_snapshot(
    refreshed: Vec<AccountStatusRefresh>,
    source_url: &str,
    refresh_interval_seconds: u64,
) -> CodexRateLimitStatus {
    let checked_at = now_ms();
    let mut accounts = Vec::new();
    let mut buckets = Vec::new();
    let configured_count = refreshed.len();
    let mut active_count = 0_usize;
    let mut errors = Vec::new();
    for item in refreshed {
        let account = account_status_from_refresh(&item);
        if account.status == KEY_STATUS_ACTIVE {
            active_count += 1;
            if let Some(error) = account.usage_error_message.as_ref() {
                errors.push(format!("{}: {}", account.name, error));
            }
        }
        if let AccountStatusRefresh::Ready {
            buckets: account_buckets, ..
        } = item
        {
            buckets.extend(account_buckets);
        }
        accounts.push(account);
    }
    let last_success_at = accounts
        .iter()
        .filter_map(|account| account.last_usage_success_at)
        .max();

    let status = if active_count == 0 {
        "error"
    } else if !errors.is_empty() {
        "degraded"
    } else {
        "ready"
    };
    let error_message = if active_count == 0 {
        Some(format!(
            "no active codex accounts available out of {} configured account(s)",
            configured_count
        ))
    } else if errors.is_empty() {
        None
    } else {
        Some(format!(
            "usage refresh degraded for {} active account(s): {}",
            errors.len(),
            errors.join(" | ")
        ))
    };
    CodexRateLimitStatus {
        status: status.to_string(),
        refresh_interval_seconds,
        last_checked_at: Some(checked_at),
        last_success_at,
        source_url: source_url.to_string(),
        error_message,
        accounts,
        buckets,
    }
}

#[cfg(test)]
fn account_ready_status<A: CodexStatusAccount>(
    account: &A,
    checked_at: i64,
    buckets: &[CodexRateLimitBucket],
) -> CodexPublicAccountStatus {
    account_ready_status_with_reset(
        account,
        checked_at,
        buckets,
        account.rate_limit_reset_credits_available(),
    )
}

fn account_ready_status_with_reset<A: CodexStatusAccount>(
    account: &A,
    checked_at: i64,
    buckets: &[CodexRateLimitBucket],
    reset_credits_available: Option<i64>,
) -> CodexPublicAccountStatus {
    let primary = buckets.iter().find(|bucket| bucket.is_primary);
    CodexPublicAccountStatus {
        name: account.name().to_string(),
        status: account.status().to_string(),
        plan_type: primary.and_then(|bucket| bucket.plan_type.clone()),
        primary_remaining_percent: primary
            .and_then(|bucket| bucket.primary.as_ref())
            .map(|window| window.remaining_percent),
        secondary_remaining_percent: primary
            .and_then(|bucket| bucket.secondary.as_ref())
            .map(|window| window.remaining_percent),
        rate_limit_reset_credits_available: reset_credits_available,
        last_usage_checked_at: Some(checked_at),
        last_usage_success_at: Some(checked_at),
        usage_error_message: None,
    }
}

fn account_error_status<A: CodexStatusAccount>(
    account: &A,
    checked_at: i64,
    message: &str,
) -> CodexPublicAccountStatus {
    CodexPublicAccountStatus {
        name: account.name().to_string(),
        status: account.status().to_string(),
        plan_type: account.plan_type().map(str::to_string),
        primary_remaining_percent: account.primary_remaining_percent(),
        secondary_remaining_percent: account.secondary_remaining_percent(),
        rate_limit_reset_credits_available: account.rate_limit_reset_credits_available(),
        last_usage_checked_at: Some(checked_at),
        last_usage_success_at: account.last_usage_success_at(),
        usage_error_message: Some(message.to_string()),
    }
}

fn map_rate_limit_status_payload(payload: UsageStatusPayload) -> MappedUsageStatus {
    let plan_type = payload.plan_type.as_deref().map(normalize_plan_type_label);
    let mut buckets = vec![CodexRateLimitBucket {
        limit_id: "codex".to_string(),
        limit_name: None,
        normal_model_slug: None,
        allowed: payload
            .rate_limit
            .as_ref()
            .and_then(|details| details.allowed),
        display_name: "codex".to_string(),
        is_primary: true,
        plan_type: plan_type.clone(),
        primary: payload
            .rate_limit
            .as_ref()
            .and_then(|details| details.primary_window.as_ref())
            .map(map_rate_limit_window),
        secondary: payload
            .rate_limit
            .as_ref()
            .and_then(|details| details.secondary_window.as_ref())
            .map(map_rate_limit_window),
        credits: payload.credits.as_ref().map(map_credits_view),
        account_name: None,
    }];
    buckets.extend(
        payload
            .additional_rate_limits
            .unwrap_or_default()
            .into_iter()
            .map(|details| {
                let limit_id = details
                    .metered_feature
                    .as_deref()
                    .map(normalize_limit_id)
                    .unwrap_or_else(|| "codex_other".to_string());
                let display_name = details
                    .limit_name
                    .clone()
                    .or_else(|| details.metered_feature.clone())
                    .unwrap_or_else(|| limit_id.clone());
                CodexRateLimitBucket {
                    limit_id,
                    limit_name: details.limit_name.clone(),
                    normal_model_slug: details.normal_model_slug.clone(),
                    allowed: details.rate_limit.as_ref().and_then(|limit| limit.allowed),
                    display_name,
                    is_primary: false,
                    plan_type: plan_type.clone(),
                    primary: details
                        .rate_limit
                        .as_ref()
                        .and_then(|rate_limit| rate_limit.primary_window.as_ref())
                        .map(map_rate_limit_window),
                    secondary: details
                        .rate_limit
                        .as_ref()
                        .and_then(|rate_limit| rate_limit.secondary_window.as_ref())
                        .map(map_rate_limit_window),
                    credits: None,
                    account_name: None,
                }
            }),
    );
    MappedUsageStatus {
        buckets,
        reset_credits_available: payload
            .rate_limit_reset_credits
            .map(|credits| credits.available_count),
    }
}

fn map_rate_limit_window(window: &UsageRateLimitWindow) -> CodexRateLimitWindow {
    let used_percent = window.used_percent.clamp(0.0, 100.0);
    CodexRateLimitWindow {
        used_percent,
        remaining_percent: (100.0 - used_percent).clamp(0.0, 100.0),
        window_duration_mins: window.limit_window_seconds.map(seconds_to_window_minutes),
        resets_at: window.reset_at,
    }
}

fn map_credits_view(credits: &UsageCreditsDetails) -> CodexCredits {
    CodexCredits {
        has_credits: credits.has_credits,
        unlimited: credits.unlimited,
        balance: credits.balance.as_ref().map(balance_value_to_string),
    }
}

fn balance_value_to_string(value: &UsageBalanceValue) -> String {
    match value {
        UsageBalanceValue::String(value) => value.trim().to_string(),
        UsageBalanceValue::Number(value) => format!("{value:.2}"),
        UsageBalanceValue::Integer(value) => value.to_string(),
    }
}

fn compute_usage_url(upstream_base: &str) -> String {
    let normalized = upstream_base.trim_end_matches('/');
    let lower = normalized.to_ascii_lowercase();
    if lower.contains("/backend-api/codex") {
        format!("{}/wham/usage", strip_ascii_case_suffix(normalized, "/codex"))
    } else if lower.contains("/backend-api") {
        format!("{normalized}/wham/usage")
    } else {
        format!("{normalized}/api/codex/usage")
    }
}

fn compute_reset_credit_consume_url(upstream_base: &str) -> String {
    let normalized = upstream_base.trim_end_matches('/');
    let lower = normalized.to_ascii_lowercase();
    if lower.contains("/backend-api/codex") {
        format!(
            "{}/wham/rate-limit-reset-credits/consume",
            strip_ascii_case_suffix(normalized, "/codex")
        )
    } else if lower.contains("/backend-api") {
        format!("{normalized}/wham/rate-limit-reset-credits/consume")
    } else {
        format!("{normalized}/api/codex/rate-limit-reset-credits/consume")
    }
}

fn compute_reset_credit_details_url(upstream_base: &str) -> String {
    let normalized = upstream_base.trim_end_matches('/');
    let lower = normalized.to_ascii_lowercase();
    if lower.contains("/backend-api/codex") {
        format!("{}/wham/rate-limit-reset-credits", strip_ascii_case_suffix(normalized, "/codex"))
    } else if lower.contains("/backend-api") {
        format!("{normalized}/wham/rate-limit-reset-credits")
    } else {
        format!("{normalized}/api/codex/rate-limit-reset-credits")
    }
}

fn strip_ascii_case_suffix<'a>(value: &'a str, suffix: &str) -> &'a str {
    let Some(start) = value.len().checked_sub(suffix.len()) else {
        return value;
    };
    if value
        .get(start..)
        .map(|tail| tail.eq_ignore_ascii_case(suffix))
        .unwrap_or(false)
    {
        value.get(..start).unwrap_or(value)
    } else {
        value
    }
}

fn seconds_to_window_minutes(seconds: i64) -> i64 {
    (seconds.max(0) + 59) / 60
}

fn normalize_plan_type_label(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return "unknown".to_string();
    }
    let mut chars = trimmed.chars();
    match chars.next() {
        Some(first) => format!("{}{}", first.to_ascii_uppercase(), chars.as_str()),
        None => "unknown".to_string(),
    }
}

fn normalize_limit_id(raw: &str) -> String {
    raw.trim().to_ascii_lowercase().replace('-', "_")
}

fn codex_user_agent(client_version: &str) -> String {
    format!("codex_cli_rs/{client_version}")
}

fn next_codex_refresh_delay(config: &AdminRuntimeConfig) -> Duration {
    let min = config.codex_status_refresh_min_interval_seconds;
    let max = config.codex_status_refresh_max_interval_seconds.max(min);
    let seconds = rand::rng().random_range(min..=max);
    Duration::from_secs(seconds)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    #[test]
    fn usage_preserves_reserve_quota_and_normal_model_metadata() {
        let payload = serde_json::from_value(serde_json::json!({
            "rate_limit":{"allowed":false},
            "additional_rate_limits":[{"metered_feature":"base_model_inference", "limit_name":"gpt-reserve", "normal_model_slug":"gpt-5.6-luna", "rate_limit":{"allowed":true, "primary_window":{"used_percent":10.0}}}]
        })).expect("valid protocol fixture");
        let status = super::map_rate_limit_status_payload(payload);
        assert_eq!(status.buckets[0].allowed, Some(false));
        let reserve = &status.buckets[1];
        assert_eq!(reserve.limit_id, "base_model_inference");
        assert_eq!(reserve.limit_name.as_deref(), Some("gpt-reserve"));
        assert_eq!(reserve.normal_model_slug.as_deref(), Some("gpt-5.6-luna"));
        assert_eq!(reserve.allowed, Some(true));
        assert_eq!(
            reserve
                .primary
                .as_ref()
                .expect("valid protocol fixture")
                .remaining_percent,
            90.0
        );
    }
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use axum::{
        extract::State,
        http::{HeaderMap, StatusCode},
        response::{IntoResponse, Response},
        routing::{get, post},
        Json, Router,
    };
    use llm_access_core::{
        provider::RouteStrategy,
        store::{
            AuthenticatedKey, ProviderCodexAuthUpdate, ProviderKiroAuthUpdate, ProviderKiroRoute,
        },
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    #[derive(Debug, Clone, PartialEq)]
    struct CapturedResetCreditRequest {
        endpoint: &'static str,
        authorization: Option<String>,
        body: Option<serde_json::Value>,
    }

    #[derive(Default)]
    struct ResetCreditUpstreamCapture {
        requests: Mutex<Vec<CapturedResetCreditRequest>>,
    }

    async fn fake_reset_credit_details(
        State(capture): State<Arc<ResetCreditUpstreamCapture>>,
        headers: HeaderMap,
    ) -> Response {
        let authorization = headers
            .get(reqwest::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        capture
            .requests
            .lock()
            .expect("capture requests")
            .push(CapturedResetCreditRequest {
                endpoint: "details",
                authorization: authorization.clone(),
                body: None,
            });
        if authorization.as_deref() == Some("Bearer old-token") {
            return (
                StatusCode::UNAUTHORIZED,
                [("x-request-id", "details-unauthorized")],
                "unauthorized",
            )
                .into_response();
        }
        (
            StatusCode::OK,
            [
                ("x-oai-request-id", "oai-details-request"),
                ("x-request-id", "fallback-details-request"),
            ],
            Json(serde_json::json!({
                "available_count": 2,
                "credits": [{
                    "id": "credit-1",
                    "reset_type": "codex_rate_limits",
                    "status": "available",
                    "granted_at": "2026-06-17T00:00:00Z",
                    "expires_at": "2026-07-17T00:00:00Z",
                    "title": "Full reset",
                    "description": "Ready to redeem",
                    "ignored_backend_field": "preserved-by-omission"
                }, {
                    "id": "credit-2",
                    "reset_type": "codex_rate_limits",
                    "status": "redeemed",
                    "granted_at": "2026-06-18T00:00:00Z",
                    "expires_at": null,
                    "title": null,
                    "description": null
                }]
            })),
        )
            .into_response()
    }

    async fn fake_reset_credit_consume(
        State(capture): State<Arc<ResetCreditUpstreamCapture>>,
        headers: HeaderMap,
        Json(body): Json<serde_json::Value>,
    ) -> Response {
        let authorization = headers
            .get(reqwest::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        capture
            .requests
            .lock()
            .expect("capture requests")
            .push(CapturedResetCreditRequest {
                endpoint: "consume",
                authorization: authorization.clone(),
                body: Some(body),
            });
        if authorization.as_deref() == Some("Bearer old-token") {
            return (
                StatusCode::UNAUTHORIZED,
                [("x-oai-request-id", "consume-unauthorized")],
                "unauthorized",
            )
                .into_response();
        }
        (
            StatusCode::OK,
            [("x-request-id", "fallback-consume-request")],
            Json(serde_json::json!({
                "code": "reset",
                "windows_reset": 2
            })),
        )
            .into_response()
    }

    async fn spawn_reset_credit_upstream(capture: Arc<ResetCreditUpstreamCapture>) -> String {
        let app = Router::new()
            .route("/api/codex/rate-limit-reset-credits", get(fake_reset_credit_details))
            .route("/api/codex/rate-limit-reset-credits/consume", post(fake_reset_credit_consume))
            .with_state(capture);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind reset-credit upstream");
        let base_url = format!("http://{}", listener.local_addr().expect("local addr"));
        tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve reset-credit upstream");
        });
        base_url
    }

    fn reset_credit_route(access_token: &str) -> ProviderCodexRoute {
        ProviderCodexRoute {
            rpm_identity: "account-1".to_string(),
            account_name: "codex-primary".to_string(),
            installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".to_string(),
            account_group_id_at_event: None,
            route_strategy_at_event: RouteStrategy::Auto,
            auth_json: serde_json::json!({
                "access_token": access_token,
                "account_id": "account-1"
            })
            .to_string(),
            map_gpt53_codex_to_spark: false,
            auth_refresh_enabled: true,
            default_environment: None,
            session_capacity: Default::default(),
            moderation_enabled: false,
            codex_fast_enabled: false,
            codex_fast_mode: llm_access_core::store::CodexFastMode::ForceOff,
            codex_strict_session_rejection_enabled: false,
            codex_image_generation_enabled: false,
            codex_image_direct_generation_enabled: false,
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            account_request_max_concurrency: None,
            account_request_rpm_limit: llm_access_core::store::DEFAULT_CODEX_ACCOUNT_RPM_LIMIT,
            account_request_min_start_interval_ms: None,
            account_codex_fast_enabled: false,
            account_codex_image_generation_enabled: false,
            account_codex_image_generation_max_concurrency:
                llm_access_core::store::DEFAULT_CODEX_IMAGE_GENERATION_MAX_CONCURRENCY,
            cached_error_message: None,
            proxy: None,
        }
    }

    struct ResetCreditTokenSwapStore {
        latest_route: ProviderCodexRoute,
    }

    #[async_trait]
    impl ProviderRouteStore for ResetCreditTokenSwapStore {
        async fn resolve_codex_route(
            &self,
            _key: &AuthenticatedKey,
        ) -> anyhow::Result<Option<ProviderCodexRoute>> {
            Ok(Some(self.latest_route.clone()))
        }

        async fn resolve_codex_account_route(
            &self,
            account_name: &str,
        ) -> anyhow::Result<Option<ProviderCodexRoute>> {
            Ok((account_name == self.latest_route.account_name).then(|| self.latest_route.clone()))
        }

        async fn resolve_kiro_route(
            &self,
            _key: &AuthenticatedKey,
        ) -> anyhow::Result<Option<ProviderKiroRoute>> {
            Ok(None)
        }

        async fn save_kiro_auth_update(
            &self,
            _update: ProviderKiroAuthUpdate,
        ) -> anyhow::Result<()> {
            Ok(())
        }

        async fn save_codex_auth_update(
            &self,
            _update: ProviderCodexAuthUpdate,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn reset_credit_details_preserve_backend_fields_and_retry_401() {
        let capture = Arc::new(ResetCreditUpstreamCapture::default());
        let base_url = spawn_reset_credit_upstream(Arc::clone(&capture)).await;
        let initial_route = reset_credit_route("old-token");
        let route_store = ResetCreditTokenSwapStore {
            latest_route: reset_credit_route("new-token"),
        };

        let result = list_route_reset_credit_details_at_base(
            &initial_route,
            &route_store,
            &AdminRuntimeConfig::default(),
            &base_url,
        )
        .await
        .expect("reset-credit details");

        assert_eq!(result.details.available_count, 2);
        assert_eq!(result.details.credits, vec![
            RateLimitResetCreditDetails {
                id: "credit-1".to_string(),
                reset_type: "codex_rate_limits".to_string(),
                status: "available".to_string(),
                granted_at: "2026-06-17T00:00:00Z".to_string(),
                expires_at: Some("2026-07-17T00:00:00Z".to_string()),
                title: Some("Full reset".to_string()),
                description: Some("Ready to redeem".to_string()),
            },
            RateLimitResetCreditDetails {
                id: "credit-2".to_string(),
                reset_type: "codex_rate_limits".to_string(),
                status: "redeemed".to_string(),
                granted_at: "2026-06-18T00:00:00Z".to_string(),
                expires_at: None,
                title: None,
                description: None,
            },
        ]);
        assert_eq!(result.upstream_request_id.as_deref(), Some("oai-details-request"));
        let requests = capture.requests.lock().expect("capture requests");
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.endpoint == "details")
                .filter_map(|request| request.authorization.as_deref())
                .collect::<Vec<_>>(),
            vec!["Bearer old-token", "Bearer new-token"]
        );
    }

    #[tokio::test]
    async fn reset_credit_consume_reuses_binding_after_401_and_captures_fallback_request_id() {
        let capture = Arc::new(ResetCreditUpstreamCapture::default());
        let base_url = spawn_reset_credit_upstream(Arc::clone(&capture)).await;
        let initial_route = reset_credit_route("old-token");
        let route_store = ResetCreditTokenSwapStore {
            latest_route: reset_credit_route("new-token"),
        };

        let result = consume_route_reset_credit_at_base(
            &initial_route,
            &route_store,
            &AdminRuntimeConfig::default(),
            "idempotency-1",
            Some("credit-1"),
            &base_url,
        )
        .await
        .expect("consume reset credit");

        assert_eq!(result.code, "reset");
        assert_eq!(result.windows_reset, 2);
        assert_eq!(result.upstream_request_id.as_deref(), Some("fallback-consume-request"));
        let requests = capture.requests.lock().expect("capture requests");
        let consume = requests
            .iter()
            .filter(|request| request.endpoint == "consume")
            .collect::<Vec<_>>();
        assert_eq!(consume.len(), 2);
        assert_eq!(consume[0].authorization.as_deref(), Some("Bearer old-token"));
        assert_eq!(consume[1].authorization.as_deref(), Some("Bearer new-token"));
        assert_eq!(consume[0].body, consume[1].body);
        assert_eq!(
            consume[0].body,
            Some(serde_json::json!({
                "redeem_request_id": "idempotency-1",
                "credit_id": "credit-1"
            }))
        );
    }

    #[test]
    fn reset_credit_upstream_failure_classification_is_typed() {
        assert_eq!(
            reset_credit_failure_kind_for_status(StatusCode::UNAUTHORIZED),
            ResetCreditUpstreamFailureKind::Retryable
        );
        assert_eq!(
            reset_credit_failure_kind_for_status(StatusCode::TOO_MANY_REQUESTS),
            ResetCreditUpstreamFailureKind::Retryable
        );
        assert_eq!(
            reset_credit_failure_kind_for_status(StatusCode::INTERNAL_SERVER_ERROR),
            ResetCreditUpstreamFailureKind::Retryable
        );
        assert_eq!(
            reset_credit_failure_kind_for_status(StatusCode::BAD_REQUEST),
            ResetCreditUpstreamFailureKind::Permanent
        );

        let mut headers = reqwest::header::HeaderMap::new();
        headers
            .insert("x-oai-request-id", reqwest::header::HeaderValue::from_static("parse-request"));
        let error =
            decode_reset_credit_consume_response(reqwest::StatusCode::OK, &headers, "not-json")
                .expect_err("invalid 2xx JSON must be retryable");
        assert_eq!(error.kind, ResetCreditUpstreamFailureKind::Retryable);
        assert_eq!(error.upstream_request_id.as_deref(), Some("parse-request"));
    }

    #[test]
    fn reset_credit_end_to_end_timeout_fits_inside_claim_lease() {
        assert!(
            RESET_CREDIT_UPSTREAM_OPERATION_TIMEOUT.as_millis()
                < llm_access_core::store::MAX_CODEX_RESET_CREDIT_LEASE_MS as u128
        );
        assert!(
            RESET_CREDIT_HTTP_REQUEST_TIMEOUT.as_millis() * 2
                < RESET_CREDIT_UPSTREAM_OPERATION_TIMEOUT.as_millis()
        );
    }

    #[tokio::test]
    async fn reset_credit_response_body_rejects_oversized_content_length() {
        let url = serve_one_reset_credit_http_response(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                RESET_CREDIT_CONSUME_BODY_MAX_BYTES + 1
            )
            .into_bytes(),
        )
        .await;
        let response = reqwest::Client::new()
            .get(url)
            .send()
            .await
            .expect("response");

        let error = read_reset_credit_response_body(
            response,
            RESET_CREDIT_CONSUME_BODY_MAX_BYTES,
            Some("content-length-request".to_string()),
        )
        .await
        .expect_err("oversized content length");

        assert_eq!(error.kind, ResetCreditUpstreamFailureKind::Retryable);
        assert_eq!(error.audit_code, "upstream_invalid_response");
        assert_eq!(error.upstream_request_id.as_deref(), Some("content-length-request"));
    }

    #[tokio::test]
    async fn reset_credit_response_body_rejects_chunked_stream_past_cap() {
        let oversized = vec![b'a'; RESET_CREDIT_CONSUME_BODY_MAX_BYTES + 1];
        let mut raw =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n".to_vec();
        raw.extend_from_slice(format!("{:x}\r\n", oversized.len()).as_bytes());
        raw.extend_from_slice(&oversized);
        raw.extend_from_slice(b"\r\n0\r\n\r\n");
        let url = serve_one_reset_credit_http_response(raw).await;
        let response = reqwest::Client::new()
            .get(url)
            .send()
            .await
            .expect("response");

        let error = read_reset_credit_response_body(
            response,
            RESET_CREDIT_CONSUME_BODY_MAX_BYTES,
            Some("chunked-request".to_string()),
        )
        .await
        .expect_err("oversized chunked body");

        assert_eq!(error.kind, ResetCreditUpstreamFailureKind::Retryable);
        assert_eq!(error.audit_code, "upstream_invalid_response");
        assert_eq!(error.upstream_request_id.as_deref(), Some("chunked-request"));
    }

    #[test]
    fn reset_credit_details_reject_too_many_credits_and_oversized_fields() {
        let credit = serde_json::json!({
            "id": "credit-1",
            "reset_type": "codex_rate_limits",
            "status": "available",
            "granted_at": "2026-06-17T00:00:00Z",
            "expires_at": null,
            "title": null,
            "description": null
        });
        let too_many = serde_json::json!({
            "available_count": RESET_CREDIT_DETAILS_MAX_CREDITS + 1,
            "credits": vec![credit.clone(); RESET_CREDIT_DETAILS_MAX_CREDITS + 1]
        });
        let error = decode_reset_credit_details_response(
            reqwest::StatusCode::OK,
            Some("too-many-request".to_string()),
            &serde_json::to_string(&too_many).expect("details JSON"),
        )
        .expect_err("too many credits");
        assert_eq!(error.audit_code, "upstream_invalid_response");

        for (field, value) in [
            ("id", "x".repeat(RESET_CREDIT_DETAILS_ID_MAX_BYTES + 1)),
            ("reset_type", "x".repeat(RESET_CREDIT_DETAILS_RESET_TYPE_MAX_BYTES + 1)),
            ("status", "x".repeat(RESET_CREDIT_DETAILS_STATUS_MAX_BYTES + 1)),
            ("title", "x".repeat(RESET_CREDIT_DETAILS_TITLE_MAX_BYTES + 1)),
            ("description", "x".repeat(RESET_CREDIT_DETAILS_DESCRIPTION_MAX_BYTES + 1)),
        ] {
            let mut oversized = credit.clone();
            oversized[field] = serde_json::Value::String(value);
            let details = serde_json::json!({
                "available_count": 1,
                "credits": [oversized]
            });
            let error = decode_reset_credit_details_response(
                reqwest::StatusCode::OK,
                Some(format!("oversized-{field}")),
                &serde_json::to_string(&details).expect("details JSON"),
            )
            .expect_err("oversized details field");
            assert_eq!(error.kind, ResetCreditUpstreamFailureKind::Retryable);
            assert_eq!(error.audit_code, "upstream_invalid_response");
        }
    }

    async fn serve_one_reset_credit_http_response(raw_response: Vec<u8>) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind reset-credit response server");
        let addr = listener.local_addr().expect("listener address");
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept request");
            let mut request_buffer = [0u8; 1024];
            let _ = stream.read(&mut request_buffer).await;
            stream
                .write_all(&raw_response)
                .await
                .expect("write response");
        });
        format!("http://{addr}/reset-credit")
    }

    fn sample_admin_account(name: &str) -> AdminCodexAccount {
        AdminCodexAccount {
            rate_limit_buckets: Vec::new(),
            subscription: None,
            name: name.to_string(),
            installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".to_string(),
            status: KEY_STATUS_ACTIVE.to_string(),
            account_id: Some(format!("acct-{name}")),
            email: Some(format!("{name}@example.com")),
            plan_type: None,
            route_weight_tier: "auto".to_string(),
            primary_remaining_percent: None,
            secondary_remaining_percent: None,
            rate_limit_reset_credits_available: None,
            auto_reset_rate_limit_enabled: false,
            auto_reset_rate_limit_threshold_percent:
                llm_access_core::store::DEFAULT_CODEX_AUTO_RESET_RATE_LIMIT_THRESHOLD_PERCENT,
            map_gpt53_codex_to_spark: false,
            auto_refresh_enabled: true,
            default_environment: None,
            session_capacity: Default::default(),
            request_max_concurrency: None,
            request_rpm_limit: llm_access_core::store::DEFAULT_CODEX_ACCOUNT_RPM_LIMIT,
            request_min_start_interval_ms: None,
            codex_image_generation_enabled: false,
            codex_fast_enabled: false,
            codex_image_generation_max_concurrency:
                llm_access_core::store::DEFAULT_CODEX_IMAGE_GENERATION_MAX_CONCURRENCY,
            proxy_mode: "inherit".to_string(),
            proxy_config_id: None,
            effective_proxy_source: "binding".to_string(),
            effective_proxy_url: None,
            effective_proxy_config_name: None,
            last_refresh: Some(100),
            access_token_expires_at: None,
            auth_refresh_error_message: None,
            last_usage_checked_at: None,
            last_usage_success_at: None,
            usage_error_message: None,
        }
    }

    fn sample_refresh_target(name: &str) -> CodexStatusRefreshTarget {
        CodexStatusRefreshTarget {
            name: name.to_string(),
            status: KEY_STATUS_ACTIVE.to_string(),
            auto_reset_rate_limit_enabled: false,
            auto_reset_rate_limit_threshold_percent:
                llm_access_core::store::DEFAULT_CODEX_AUTO_RESET_RATE_LIMIT_THRESHOLD_PERCENT,
        }
    }

    fn sample_public_account_status(
        primary_remaining_percent: Option<f64>,
        secondary_remaining_percent: Option<f64>,
        reset_credits_available: i64,
    ) -> CodexPublicAccountStatus {
        CodexPublicAccountStatus {
            name: "codex-primary".to_string(),
            status: KEY_STATUS_ACTIVE.to_string(),
            plan_type: Some("Pro".to_string()),
            primary_remaining_percent,
            secondary_remaining_percent,
            rate_limit_reset_credits_available: Some(reset_credits_available),
            last_usage_checked_at: Some(100),
            last_usage_success_at: Some(100),
            usage_error_message: None,
        }
    }

    fn reset_credit_details(
        id: &str,
        status: &str,
        expires_at: Option<&str>,
    ) -> RateLimitResetCreditDetails {
        RateLimitResetCreditDetails {
            id: id.to_string(),
            reset_type: "codex_rate_limits".to_string(),
            status: status.to_string(),
            granted_at: "2026-01-01T00:00:00Z".to_string(),
            expires_at: expires_at.map(str::to_string),
            title: None,
            description: None,
        }
    }

    #[test]
    fn automatic_reset_requires_enabled_fresh_capacity_below_threshold() {
        let below_primary = sample_public_account_status(Some(2.9), Some(80.0), 1);
        assert!(auto_reset_rate_limit_required(true, 3, &below_primary));

        let at_threshold = sample_public_account_status(Some(3.0), None, 1);
        assert!(!auto_reset_rate_limit_required(true, 3, &at_threshold));

        let below_secondary = sample_public_account_status(Some(80.0), Some(1.0), 1);
        assert!(auto_reset_rate_limit_required(true, 3, &below_secondary));
        assert!(!auto_reset_rate_limit_required(false, 3, &below_secondary));

        let no_credit = sample_public_account_status(Some(1.0), None, 0);
        assert!(!auto_reset_rate_limit_required(true, 3, &no_credit));
        assert!(!auto_reset_rate_limit_required(true, 0, &below_primary));
        assert!(!auto_reset_rate_limit_required(true, 101, &below_primary));
    }

    #[test]
    fn automatic_reset_selects_soonest_future_available_credit() {
        let details = RateLimitResetCreditsDetails {
            available_count: 5,
            credits: vec![
                reset_credit_details("late", "available", Some("2026-08-01T00:00:00Z")),
                reset_credit_details("expired", "available", Some("1970-01-01T00:00:00Z")),
                reset_credit_details("missing-expiry", "available", None),
                reset_credit_details("invalid-expiry", "available", Some("tomorrow")),
                reset_credit_details("soon", "available", Some("2026-07-26T00:00:00Z")),
                reset_credit_details("used", "consumed", Some("2026-07-25T00:00:01Z")),
            ],
        };

        let selected = soonest_expiring_available_reset_credit(&details, 0)
            .expect("future available reset credit");
        assert_eq!(selected.id, "soon");

        let mut unavailable = details;
        unavailable.available_count = 0;
        assert!(soonest_expiring_available_reset_credit(&unavailable, 0).is_none());
    }

    #[test]
    fn automatic_reset_idempotency_key_is_stable_and_bounded() {
        let first = automatic_reset_credit_idempotency_key("codex-primary", "credit-1");
        let replay = automatic_reset_credit_idempotency_key("codex-primary", "credit-1");
        let other = automatic_reset_credit_idempotency_key("codex-primary", "credit-2");

        assert_eq!(first, replay);
        assert_ne!(first, other);
        assert!(
            first.len() <= llm_access_core::store::CODEX_RESET_CREDIT_IDEMPOTENCY_KEY_MAX_BYTES
        );
    }

    fn sample_bucket(account_name: &str, primary: f64, secondary: f64) -> CodexRateLimitBucket {
        CodexRateLimitBucket {
            limit_id: "codex".to_string(),
            limit_name: None,
            normal_model_slug: None,
            allowed: None,
            display_name: "codex".to_string(),
            is_primary: true,
            plan_type: Some("Pro".to_string()),
            primary: Some(CodexRateLimitWindow {
                used_percent: 100.0 - primary,
                remaining_percent: primary,
                window_duration_mins: Some(300),
                resets_at: Some(2000),
            }),
            secondary: Some(CodexRateLimitWindow {
                used_percent: 100.0 - secondary,
                remaining_percent: secondary,
                window_duration_mins: Some(10080),
                resets_at: Some(3000),
            }),
            credits: None,
            account_name: Some(account_name.to_string()),
        }
    }

    #[tokio::test]
    async fn scheduled_refresh_reconciles_disabled_inventory_without_erasing_snapshots() {
        let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
            return;
        };
        let repo = Arc::new(
            llm_access_store::postgres::PostgresControlRepository::connect(&url, None)
                .await
                .expect("isolated test database"),
        );
        let name = "disabled-snapshot-scheduler-fixture";
        let original = repo
            .codex_rate_limit_status()
            .await
            .expect("original snapshot");
        repo.create_admin_codex_account(llm_access_core::store::NewAdminCodexAccount {
            name: name.into(),
            installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".into(),
            account_id: Some("fixture-account".into()),
            auth_json: r#"{"access_token":"fixture"}"#.into(),
            map_gpt53_codex_to_spark: false,
            auto_refresh_enabled: true,
            route_weight_tier: None,
            default_environment:
                llm_access_core::store::CodexDefaultEnvironment::virtual_workspace(
                    "snapshot-fixture",
                    "UTC",
                )
                .expect("environment"),
            created_at_ms: 1000,
        })
        .await
        .expect("create fixture account");
        let account = sample_admin_account(name);
        let bucket = sample_bucket(name, 70.0, 80.0);
        repo.save_codex_rate_limit_status(build_status_snapshot(
            vec![AccountStatusRefresh::Ready {
                account: account_ready_status(&account, 900, std::slice::from_ref(&bucket)),
                buckets: vec![bucket.clone()],
            }],
            "fixture",
            300,
        ))
        .await
        .expect("persist good snapshot");
        repo.patch_admin_codex_account(name, llm_access_core::store::AdminCodexAccountPatch {
            status: Some("disabled".into()),
            updated_at_ms: 1000,
            ..Default::default()
        })
        .await
        .expect("disable account");
        let provider = CodexStatusRefreshProvider {
            config_store: repo.clone(),
            account_store: repo.clone(),
            route_store: repo.clone(),
            status_store: repo.clone(),
            reset_credit_store: repo.clone(),
            snapshot_lock: &CODEX_STATUS_SNAPSHOT_LOCK,
        };
        for _ in 0..2 {
            let tasks = provider.list_tasks().await.expect("scheduled inventory");
            assert!(tasks.iter().all(|task| {
                task.payload::<CodexRefreshTaskPayload>()
                    .expect("payload")
                    .account
                    .name
                    != name
            }));
            let stored = repo
                .codex_rate_limit_status()
                .await
                .expect("retained snapshot");
            let row = stored
                .accounts
                .iter()
                .find(|a| a.name == name)
                .expect("disabled row");
            assert_eq!(row.status, "disabled");
            assert_eq!(row.last_usage_success_at, Some(900));
            assert!(stored.buckets.contains(&bucket));
        }
        repo.delete_admin_codex_account(name)
            .await
            .expect("remove fixture");
        repo.save_codex_rate_limit_status(original)
            .await
            .expect("restore test snapshot");
    }

    #[test]
    fn disabled_snapshots_survive_reconciliation_manual_failure_and_other_account_refresh() {
        let mut disabled = sample_admin_account("alpha");
        let active = sample_admin_account("beta");
        let bucket = sample_bucket("alpha", 70.0, 80.0);
        let existing = build_status_snapshot(
            vec![AccountStatusRefresh::Ready {
                account: account_ready_status(&disabled, 900, std::slice::from_ref(&bucket)),
                buckets: vec![bucket.clone()],
            }],
            "fixture",
            300,
        );
        disabled.status = "disabled".into();
        let inventory = vec![disabled.clone(), active.clone()];
        let reconciled = build_status_snapshot(
            seed_full_refresh_statuses(&inventory, Some(existing)),
            "fixture",
            300,
        );
        let disabled_view = reconciled
            .accounts
            .iter()
            .find(|a| a.name == "alpha")
            .expect("disabled snapshot");
        assert_eq!(disabled_view.status, "disabled");
        assert_eq!(disabled_view.last_usage_success_at, Some(900));
        assert_eq!(reconciled.buckets, vec![bucket.clone()]);
        let skipped = merge_account_status_refresh(
            &inventory,
            Some(reconciled),
            "alpha",
            initial_account_status(&disabled),
            "fixture",
            300,
        );
        assert_eq!(skipped.buckets, vec![bucket.clone()]);
        let failed = merge_account_status_refresh(
            &inventory,
            Some(skipped),
            "alpha",
            AccountStatusRefresh::Error {
                account: account_error_status(&disabled, 1200, "refresh_token_invalidated"),
            },
            "fixture",
            300,
        );
        assert_eq!(failed.buckets, vec![bucket.clone()]);
        let latest = merge_account_status_refresh(
            &inventory,
            Some(failed),
            "beta",
            AccountStatusRefresh::Error {
                account: account_error_status(&active, 1300, "timeout"),
            },
            "fixture",
            300,
        );
        assert_eq!(latest.buckets, vec![bucket]);
        let view = latest
            .accounts
            .iter()
            .find(|a| a.name == "alpha")
            .expect("disabled snapshot");
        assert_eq!(view.last_usage_success_at, Some(900));
        assert_eq!(view.last_usage_checked_at, Some(1200));
        assert_eq!(view.usage_error_message.as_deref(), Some("refresh_token_invalidated"));
        let public = latest.active_only();
        assert_eq!(public.accounts.len(), 1);
        assert_eq!(public.accounts[0].name, "beta");
        assert!(public.buckets.is_empty());
    }

    #[test]
    fn maps_codex_usage_payload_into_public_buckets() {
        let payload: UsageStatusPayload = serde_json::from_value(serde_json::json!({
            "plan_type": "pro",
            "rate_limit": {
                "primary_window": {
                    "used_percent": 25.0,
                    "limit_window_seconds": 18000,
                    "reset_at": 123
                }
            },
            "credits": {
                "has_credits": true,
                "unlimited": false,
                "balance": 12.5
            },
            "additional_rate_limits": [{
                "metered_feature": "model-gpt-5.1",
                "limit_name": "GPT 5.1",
                "rate_limit": {
                    "primary_window": {
                        "used_percent": 50.0
                    }
                }
            }]
        }))
        .expect("usage payload");

        let usage = map_rate_limit_status_payload(payload);
        let buckets = usage.buckets;

        assert_eq!(buckets.len(), 2);
        assert_eq!(buckets[0].plan_type.as_deref(), Some("Pro"));
        assert_eq!(
            buckets[0]
                .primary
                .as_ref()
                .map(|window| window.remaining_percent),
            Some(75.0)
        );
        assert_eq!(
            buckets[0]
                .credits
                .as_ref()
                .and_then(|credits| credits.balance.as_deref()),
            Some("12.50")
        );
        assert_eq!(buckets[1].limit_id, "model_gpt_5.1");
    }

    #[test]
    fn maps_codex_usage_payload_reset_credits_into_account_status() {
        let payload: UsageStatusPayload = serde_json::from_value(serde_json::json!({
            "plan_type": "pro",
            "rate_limit": {
                "primary_window": {
                    "used_percent": 91.0
                },
                "secondary_window": {
                    "used_percent": 87.0
                }
            },
            "rate_limit_reset_credits": {
                "available_count": 3
            }
        }))
        .expect("usage payload");

        let usage = map_rate_limit_status_payload(payload);
        let account = account_ready_status_with_reset(
            &sample_admin_account("alpha"),
            1200,
            &usage.buckets,
            usage.reset_credits_available,
        );

        assert_eq!(usage.reset_credits_available, Some(3));
        assert_eq!(account.rate_limit_reset_credits_available, Some(3));
    }

    #[test]
    fn compute_reset_credit_consume_url_matches_codex_backend_client() {
        assert_eq!(
            compute_reset_credit_consume_url("https://chatgpt.com/backend-api/codex"),
            "https://chatgpt.com/backend-api/wham/rate-limit-reset-credits/consume"
        );
        assert_eq!(
            compute_reset_credit_consume_url("https://proxy.example/backend-api"),
            "https://proxy.example/backend-api/wham/rate-limit-reset-credits/consume"
        );
        assert_eq!(
            compute_reset_credit_consume_url("https://example.com"),
            "https://example.com/api/codex/rate-limit-reset-credits/consume"
        );
    }

    #[test]
    fn compute_codex_backend_urls_strip_codex_suffix_case_insensitively() {
        assert_eq!(
            compute_usage_url("https://chatgpt.com/backend-api/Codex/"),
            "https://chatgpt.com/backend-api/wham/usage"
        );
        assert_eq!(
            compute_reset_credit_consume_url("https://chatgpt.com/backend-api/Codex"),
            "https://chatgpt.com/backend-api/wham/rate-limit-reset-credits/consume"
        );
    }

    #[test]
    fn consume_reset_credit_unknown_code_is_retryable_invalid_response() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            "x-oai-request-id",
            reqwest::header::HeaderValue::from_static("unknown-code-request"),
        );
        let error = decode_reset_credit_consume_response(
            reqwest::StatusCode::OK,
            &headers,
            r#"{"code":"future_code","windows_reset":2}"#,
        )
        .expect_err("unknown success code must not become a completed result");

        assert_eq!(error.kind, ResetCreditUpstreamFailureKind::Retryable);
        assert_eq!(error.audit_code, "upstream_invalid_response");
        assert_eq!(error.upstream_request_id.as_deref(), Some("unknown-code-request"));
    }

    #[test]
    fn reset_credit_consume_result_can_return_refresh_error_account() {
        let account = sample_admin_account("alpha");
        let error_account = account_error_status(&account, 1200, "usage refresh failed");
        let refreshed = AccountStatusRefresh::Error {
            account: error_account.clone(),
        };

        assert_eq!(account_status_from_refresh(&refreshed), error_account);
    }

    #[test]
    fn manual_account_refresh_merges_one_account_into_cached_snapshot() {
        let accounts = vec![sample_admin_account("alpha"), sample_admin_account("beta")];
        let alpha_bucket = sample_bucket("alpha", 70.0, 80.0);
        let beta_bucket = sample_bucket("beta", 62.0, 39.0);
        let existing = CodexRateLimitStatus {
            status: "ready".to_string(),
            refresh_interval_seconds: 300,
            last_checked_at: Some(900),
            last_success_at: Some(900),
            source_url: "https://chatgpt.com/backend-api/wham/usage".to_string(),
            error_message: None,
            accounts: vec![CodexPublicAccountStatus {
                name: "alpha".to_string(),
                status: KEY_STATUS_ACTIVE.to_string(),
                plan_type: Some("Pro".to_string()),
                primary_remaining_percent: Some(70.0),
                secondary_remaining_percent: Some(80.0),
                rate_limit_reset_credits_available: Some(2),
                last_usage_checked_at: Some(900),
                last_usage_success_at: Some(900),
                usage_error_message: None,
            }],
            buckets: vec![alpha_bucket],
        };
        let refreshed = AccountStatusRefresh::Ready {
            account: account_ready_status(&accounts[1], 1200, std::slice::from_ref(&beta_bucket)),
            buckets: vec![beta_bucket],
        };

        let snapshot = merge_account_status_refresh(
            &accounts,
            Some(existing),
            "beta",
            refreshed,
            "https://chatgpt.com/backend-api/wham/usage",
            300,
        );

        assert_eq!(snapshot.accounts.len(), 2);
        assert_eq!(snapshot.accounts[0].name, "alpha");
        assert_eq!(snapshot.accounts[0].secondary_remaining_percent, Some(80.0));
        assert_eq!(snapshot.accounts[0].rate_limit_reset_credits_available, Some(2));
        assert_eq!(snapshot.accounts[1].name, "beta");
        assert_eq!(snapshot.accounts[1].primary_remaining_percent, Some(62.0));
        assert_eq!(snapshot.accounts[1].secondary_remaining_percent, Some(39.0));
        assert_eq!(snapshot.buckets.len(), 2);
        assert!(snapshot
            .buckets
            .iter()
            .any(|bucket| bucket.account_name.as_deref() == Some("alpha")));
        assert!(snapshot
            .buckets
            .iter()
            .any(|bucket| bucket.account_name.as_deref() == Some("beta")));
    }

    #[test]
    fn manual_account_refresh_can_merge_against_lightweight_refresh_targets() {
        let targets = vec![sample_refresh_target("alpha"), sample_refresh_target("beta")];
        let alpha_bucket = sample_bucket("alpha", 70.0, 80.0);
        let beta_bucket = sample_bucket("beta", 62.0, 39.0);
        let existing = CodexRateLimitStatus {
            status: "ready".to_string(),
            refresh_interval_seconds: 300,
            last_checked_at: Some(900),
            last_success_at: Some(900),
            source_url: "https://chatgpt.com/backend-api/wham/usage".to_string(),
            error_message: None,
            accounts: vec![CodexPublicAccountStatus {
                name: "alpha".to_string(),
                status: KEY_STATUS_ACTIVE.to_string(),
                plan_type: Some("Pro".to_string()),
                primary_remaining_percent: Some(70.0),
                secondary_remaining_percent: Some(80.0),
                rate_limit_reset_credits_available: None,
                last_usage_checked_at: Some(900),
                last_usage_success_at: Some(900),
                usage_error_message: None,
            }],
            buckets: vec![alpha_bucket],
        };
        let refreshed = AccountStatusRefresh::Ready {
            account: account_ready_status(
                &sample_admin_account("beta"),
                1200,
                std::slice::from_ref(&beta_bucket),
            ),
            buckets: vec![beta_bucket],
        };

        let snapshot = merge_account_status_refresh(
            &targets,
            Some(existing),
            "beta",
            refreshed,
            "https://chatgpt.com/backend-api/wham/usage",
            300,
        );

        assert_eq!(snapshot.accounts.len(), 2);
        assert_eq!(snapshot.accounts[0].name, "alpha");
        assert_eq!(snapshot.accounts[1].name, "beta");
        assert_eq!(snapshot.buckets.len(), 2);
    }

    #[test]
    fn full_refresh_seed_preserves_cached_account_statuses() {
        let accounts = vec![sample_admin_account("alpha"), sample_admin_account("beta")];
        let alpha_bucket = sample_bucket("alpha", 70.0, 80.0);
        let beta_bucket = sample_bucket("beta", 62.0, 39.0);
        let existing = CodexRateLimitStatus {
            status: "ready".to_string(),
            refresh_interval_seconds: 300,
            last_checked_at: Some(900),
            last_success_at: Some(900),
            source_url: "https://chatgpt.com/backend-api/wham/usage".to_string(),
            error_message: None,
            accounts: vec![
                CodexPublicAccountStatus {
                    name: "alpha".to_string(),
                    status: KEY_STATUS_ACTIVE.to_string(),
                    plan_type: Some("Pro".to_string()),
                    primary_remaining_percent: Some(70.0),
                    secondary_remaining_percent: Some(80.0),
                    rate_limit_reset_credits_available: None,
                    last_usage_checked_at: Some(900),
                    last_usage_success_at: Some(900),
                    usage_error_message: None,
                },
                CodexPublicAccountStatus {
                    name: "beta".to_string(),
                    status: KEY_STATUS_ACTIVE.to_string(),
                    plan_type: Some("Pro".to_string()),
                    primary_remaining_percent: Some(62.0),
                    secondary_remaining_percent: Some(39.0),
                    rate_limit_reset_credits_available: None,
                    last_usage_checked_at: Some(900),
                    last_usage_success_at: Some(900),
                    usage_error_message: None,
                },
            ],
            buckets: vec![alpha_bucket, beta_bucket],
        };

        let seeded = seed_full_refresh_statuses(&accounts, Some(existing));
        let snapshot =
            build_status_snapshot(seeded, "https://chatgpt.com/backend-api/wham/usage", 300);

        assert_eq!(snapshot.status, "ready");
        assert_eq!(snapshot.accounts.len(), 2);
        assert!(snapshot
            .accounts
            .iter()
            .all(|account| account.usage_error_message.is_none()));
        assert_eq!(snapshot.accounts[0].primary_remaining_percent, Some(70.0));
        assert_eq!(snapshot.accounts[1].secondary_remaining_percent, Some(39.0));
        assert_eq!(snapshot.buckets.len(), 2);
    }

    #[test]
    fn rebase_unprocessed_refresh_statuses_keeps_newer_manual_snapshot() {
        let accounts = vec![sample_admin_account("alpha"), sample_admin_account("beta")];
        let initial = vec![
            AccountStatusRefresh::Ready {
                account: account_ready_status(
                    &accounts[0],
                    900,
                    std::slice::from_ref(&sample_bucket("alpha", 70.0, 80.0)),
                ),
                buckets: vec![sample_bucket("alpha", 70.0, 80.0)],
            },
            AccountStatusRefresh::Error {
                account: account_error_status(
                    &accounts[1],
                    910,
                    "usage refresh pending for standalone llm-access",
                ),
            },
        ];
        let latest = CodexRateLimitStatus {
            status: "ready".to_string(),
            refresh_interval_seconds: 300,
            last_checked_at: Some(1200),
            last_success_at: Some(1200),
            source_url: "https://chatgpt.com/backend-api/wham/usage".to_string(),
            error_message: None,
            accounts: vec![
                CodexPublicAccountStatus {
                    name: "alpha".to_string(),
                    status: KEY_STATUS_ACTIVE.to_string(),
                    plan_type: Some("Pro".to_string()),
                    primary_remaining_percent: Some(70.0),
                    secondary_remaining_percent: Some(80.0),
                    rate_limit_reset_credits_available: None,
                    last_usage_checked_at: Some(900),
                    last_usage_success_at: Some(900),
                    usage_error_message: None,
                },
                CodexPublicAccountStatus {
                    name: "beta".to_string(),
                    status: KEY_STATUS_ACTIVE.to_string(),
                    plan_type: Some("Plus".to_string()),
                    primary_remaining_percent: Some(99.0),
                    secondary_remaining_percent: Some(100.0),
                    rate_limit_reset_credits_available: None,
                    last_usage_checked_at: Some(1200),
                    last_usage_success_at: Some(1200),
                    usage_error_message: None,
                },
            ],
            buckets: vec![sample_bucket("alpha", 70.0, 80.0), sample_bucket("beta", 99.0, 100.0)],
        };

        let rebased = rebase_unprocessed_refresh_statuses(&accounts, initial, Some(latest), 1);

        match &rebased[1] {
            AccountStatusRefresh::Ready {
                account,
                buckets,
            } => {
                assert_eq!(account.name, "beta");
                assert_eq!(account.plan_type.as_deref(), Some("Plus"));
                assert_eq!(account.primary_remaining_percent, Some(99.0));
                assert_eq!(account.secondary_remaining_percent, Some(100.0));
                assert_eq!(account.last_usage_success_at, Some(1200));
                assert_eq!(account.usage_error_message, None);
                assert_eq!(buckets.len(), 1);
                assert_eq!(buckets[0].account_name.as_deref(), Some("beta"));
            },
            _ => panic!("expected rebased ready status"),
        }
    }

    #[test]
    fn background_snapshot_preserves_new_accounts_from_latest_snapshot() {
        let original_accounts = [sample_admin_account("alpha"), sample_admin_account("beta")];
        let current_accounts = vec![
            sample_admin_account("alpha"),
            sample_admin_account("beta"),
            sample_admin_account("gamma"),
        ];
        let alpha_old_bucket = sample_bucket("alpha", 70.0, 80.0);
        let alpha_new_bucket = sample_bucket("alpha", 55.0, 66.0);
        let beta_bucket = sample_bucket("beta", 99.0, 100.0);
        let gamma_bucket = sample_bucket("gamma", 88.0, 77.0);
        let refreshed = vec![
            AccountStatusRefresh::Ready {
                account: account_ready_status(
                    &original_accounts[0],
                    900,
                    std::slice::from_ref(&alpha_old_bucket),
                ),
                buckets: vec![alpha_old_bucket],
            },
            AccountStatusRefresh::Error {
                account: account_error_status(
                    &original_accounts[1],
                    910,
                    "usage refresh pending for standalone llm-access",
                ),
            },
        ];
        let latest = CodexRateLimitStatus {
            status: "ready".to_string(),
            refresh_interval_seconds: 300,
            last_checked_at: Some(1200),
            last_success_at: Some(1200),
            source_url: "https://chatgpt.com/backend-api/wham/usage".to_string(),
            error_message: None,
            accounts: vec![
                CodexPublicAccountStatus {
                    name: "alpha".to_string(),
                    status: KEY_STATUS_ACTIVE.to_string(),
                    plan_type: Some("Pro".to_string()),
                    primary_remaining_percent: Some(55.0),
                    secondary_remaining_percent: Some(66.0),
                    rate_limit_reset_credits_available: None,
                    last_usage_checked_at: Some(1200),
                    last_usage_success_at: Some(1200),
                    usage_error_message: None,
                },
                CodexPublicAccountStatus {
                    name: "beta".to_string(),
                    status: KEY_STATUS_ACTIVE.to_string(),
                    plan_type: Some("Plus".to_string()),
                    primary_remaining_percent: Some(99.0),
                    secondary_remaining_percent: Some(100.0),
                    rate_limit_reset_credits_available: None,
                    last_usage_checked_at: Some(1200),
                    last_usage_success_at: Some(1200),
                    usage_error_message: None,
                },
                CodexPublicAccountStatus {
                    name: "gamma".to_string(),
                    status: KEY_STATUS_ACTIVE.to_string(),
                    plan_type: Some("Plus".to_string()),
                    primary_remaining_percent: Some(88.0),
                    secondary_remaining_percent: Some(77.0),
                    rate_limit_reset_credits_available: None,
                    last_usage_checked_at: Some(1200),
                    last_usage_success_at: Some(1200),
                    usage_error_message: None,
                },
            ],
            buckets: vec![alpha_new_bucket, beta_bucket, gamma_bucket],
        };

        let snapshot = build_background_refresh_snapshot(
            &current_accounts,
            &refreshed,
            Some(latest),
            Some("alpha"),
            "https://chatgpt.com/backend-api/wham/usage",
            300,
        );

        assert_eq!(snapshot.accounts.len(), 3);
        assert_eq!(snapshot.accounts[0].name, "alpha");
        assert_eq!(snapshot.accounts[0].primary_remaining_percent, Some(70.0));
        assert_eq!(snapshot.accounts[1].name, "beta");
        assert_eq!(snapshot.accounts[1].primary_remaining_percent, Some(99.0));
        assert_eq!(snapshot.accounts[2].name, "gamma");
        assert_eq!(snapshot.accounts[2].primary_remaining_percent, Some(88.0));
        assert_eq!(snapshot.buckets.len(), 3);
        assert!(snapshot
            .buckets
            .iter()
            .any(|bucket| bucket.account_name.as_deref() == Some("gamma")));
    }

    #[test]
    fn background_refresh_preserves_last_good_account_status_after_transient_error() {
        let previous_bucket = sample_bucket("alpha", 70.0, 80.0);
        let previous = AccountStatusRefresh::Ready {
            account: account_ready_status(
                &sample_admin_account("alpha"),
                900,
                std::slice::from_ref(&previous_bucket),
            ),
            buckets: vec![previous_bucket.clone()],
        };
        let refreshed = AccountStatusRefresh::Error {
            account: account_error_status(
                &sample_admin_account("alpha"),
                1200,
                "request Codex usage status: deadline has elapsed",
            ),
        };

        let merged = merge_background_refresh_result(previous, refreshed);

        match merged {
            AccountStatusRefresh::Ready {
                account,
                buckets,
            } => {
                assert_eq!(account.primary_remaining_percent, Some(70.0));
                assert_eq!(account.secondary_remaining_percent, Some(80.0));
                assert_eq!(account.last_usage_checked_at, Some(1200));
                assert_eq!(account.last_usage_success_at, Some(900));
                assert_eq!(
                    account.usage_error_message.as_deref(),
                    Some("request Codex usage status: deadline has elapsed")
                );
                assert_eq!(buckets.len(), 1);
                assert_eq!(buckets[0].account_name.as_deref(), Some("alpha"));
            },
            _ => panic!("expected ready snapshot"),
        }
    }

    #[test]
    fn background_refresh_keeps_error_when_no_last_good_snapshot_exists() {
        let previous = AccountStatusRefresh::Error {
            account: account_error_status(
                &sample_admin_account("alpha"),
                900,
                "usage refresh pending for standalone llm-access",
            ),
        };
        let refreshed = AccountStatusRefresh::Error {
            account: account_error_status(
                &sample_admin_account("alpha"),
                1200,
                "request Codex usage status: deadline has elapsed",
            ),
        };

        let merged = merge_background_refresh_result(previous, refreshed.clone());

        match merged {
            AccountStatusRefresh::Error {
                account,
            } => {
                assert_eq!(account.last_usage_checked_at, Some(1200));
                assert_eq!(
                    account.usage_error_message.as_deref(),
                    Some("request Codex usage status: deadline has elapsed")
                );
            },
            _ => panic!("expected error snapshot"),
        }
    }

    #[test]
    fn background_refresh_keeps_snapshot_and_exposes_terminal_auth_error() {
        let previous_bucket = sample_bucket("alpha", 70.0, 80.0);
        let previous = AccountStatusRefresh::Ready {
            account: account_ready_status(
                &sample_admin_account("alpha"),
                900,
                std::slice::from_ref(&previous_bucket),
            ),
            buckets: vec![previous_bucket],
        };
        let refreshed = AccountStatusRefresh::Error {
            account: account_error_status(
                &sample_admin_account("alpha"),
                1200,
                "codex refresh token returned 401 Unauthorized: \
                 {\"error\":{\"code\":\"refresh_token_invalidated\"}}",
            ),
        };

        let merged = merge_background_refresh_result(previous, refreshed);

        match merged {
            AccountStatusRefresh::Ready {
                account,
                buckets,
            } => {
                assert_eq!(buckets.len(), 1);
                assert_eq!(account.last_usage_checked_at, Some(1200));
                assert_eq!(account.last_usage_success_at, Some(900));
                assert_eq!(
                    account.usage_error_message.as_deref(),
                    Some(
                        "codex refresh token returned 401 Unauthorized: \
                         {\"error\":{\"code\":\"refresh_token_invalidated\"}}"
                    )
                );
            },
            _ => panic!("expected historical quota snapshot with terminal auth error"),
        }
    }

    #[test]
    fn prioritize_codex_refresh_targets_retains_inventory_and_orders_oldest_first() {
        let existing = CodexRateLimitStatus {
            status: "ready".to_string(),
            refresh_interval_seconds: 300,
            last_checked_at: Some(1500),
            last_success_at: Some(1500),
            source_url: "https://chatgpt.com/backend-api/wham/usage".to_string(),
            error_message: None,
            accounts: vec![
                CodexPublicAccountStatus {
                    name: "fresh".to_string(),
                    status: KEY_STATUS_ACTIVE.to_string(),
                    plan_type: Some("Plus".to_string()),
                    primary_remaining_percent: Some(90.0),
                    secondary_remaining_percent: Some(80.0),
                    rate_limit_reset_credits_available: None,
                    last_usage_checked_at: Some(1400),
                    last_usage_success_at: Some(1400),
                    usage_error_message: None,
                },
                CodexPublicAccountStatus {
                    name: "stale".to_string(),
                    status: KEY_STATUS_ACTIVE.to_string(),
                    plan_type: Some("Plus".to_string()),
                    primary_remaining_percent: Some(30.0),
                    secondary_remaining_percent: Some(20.0),
                    rate_limit_reset_credits_available: None,
                    last_usage_checked_at: Some(600),
                    last_usage_success_at: Some(600),
                    usage_error_message: None,
                },
            ],
            buckets: vec![],
        };
        let accounts = vec![
            CodexStatusRefreshTarget {
                name: "disabled".to_string(),
                status: "disabled".to_string(),
                auto_reset_rate_limit_enabled: false,
                auto_reset_rate_limit_threshold_percent:
                    llm_access_core::store::DEFAULT_CODEX_AUTO_RESET_RATE_LIMIT_THRESHOLD_PERCENT,
            },
            CodexStatusRefreshTarget {
                name: "fresh".to_string(),
                status: KEY_STATUS_ACTIVE.to_string(),
                auto_reset_rate_limit_enabled: false,
                auto_reset_rate_limit_threshold_percent:
                    llm_access_core::store::DEFAULT_CODEX_AUTO_RESET_RATE_LIMIT_THRESHOLD_PERCENT,
            },
            CodexStatusRefreshTarget {
                name: "never".to_string(),
                status: KEY_STATUS_ACTIVE.to_string(),
                auto_reset_rate_limit_enabled: false,
                auto_reset_rate_limit_threshold_percent:
                    llm_access_core::store::DEFAULT_CODEX_AUTO_RESET_RATE_LIMIT_THRESHOLD_PERCENT,
            },
            CodexStatusRefreshTarget {
                name: "stale".to_string(),
                status: KEY_STATUS_ACTIVE.to_string(),
                auto_reset_rate_limit_enabled: false,
                auto_reset_rate_limit_threshold_percent:
                    llm_access_core::store::DEFAULT_CODEX_AUTO_RESET_RATE_LIMIT_THRESHOLD_PERCENT,
            },
        ];

        let prioritized = prioritize_codex_refresh_targets(accounts, Some(&existing));
        let names = prioritized
            .iter()
            .map(|account| account.name.as_str())
            .collect::<Vec<_>>();

        assert_eq!(names, vec!["disabled", "never", "stale", "fresh"]);
    }
}
