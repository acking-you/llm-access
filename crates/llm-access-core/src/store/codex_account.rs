//! Codex accounts: account view, paged listing/summary/query types, sort
//! modes, in-memory query filtering, refresh targets, create/patch payloads,
//! and the import-job summary/item/detail types.

use std::{
    collections::BTreeSet,
    path::{Component, Path},
    str::FromStr,
    time::SystemTime,
};

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};

use super::{KEY_STATUS_ACTIVE, KEY_STATUS_DISABLED};

/// Schema version accepted for account-owned default Codex environments.
pub const CODEX_DEFAULT_ENVIRONMENT_VERSION: u32 = 1;

const MAX_CODEX_ENVIRONMENT_PATH_BYTES: usize = 512;
const MAX_CODEX_ENVIRONMENT_ROOTS: usize = 16;
const MAX_CODEX_ENVIRONMENT_SHELL_BYTES: usize = 64;
const MAX_CODEX_ENVIRONMENT_TIMEZONE_BYTES: usize = 128;

/// Account-owned fallback used only when a Codex request supplies no native
/// `<environment_context>` fragment.
///
/// Paths live in a virtual namespace. Automatically generated defaults are
/// identity-free; custom operators should likewise avoid account, email, or
/// host-user identifiers.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CodexDefaultEnvironment {
    /// Configuration schema version.
    pub version: u32,
    /// Model-visible virtual current working directory.
    pub cwd: String,
    /// Model-visible virtual workspace roots.
    pub workspace_roots: Vec<String>,
    /// Shell name exposed to the model.
    pub shell: String,
    /// IANA timezone used for both the timezone label and request-time date.
    pub timezone: String,
}

impl CodexDefaultEnvironment {
    /// Build a normalized virtual Linux workspace below `/workspace`.
    pub fn virtual_workspace(workspace_name: &str, timezone: &str) -> Result<Self, String> {
        let workspace_name = workspace_name.trim();
        if workspace_name.is_empty()
            || workspace_name.len() > 64
            || !workspace_name
                .chars()
                .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-')
        {
            return Err("workspace name must contain 1-64 lowercase ASCII letters, digits, or \
                        hyphens"
                .to_string());
        }
        let cwd = format!("/workspace/{workspace_name}");
        Self {
            version: CODEX_DEFAULT_ENVIRONMENT_VERSION,
            cwd: cwd.clone(),
            workspace_roots: vec![cwd],
            shell: "bash".to_string(),
            timezone: timezone.to_string(),
        }
        .normalized()
    }

    /// Trim, canonicalize, and validate an account environment before storage.
    pub fn normalized(mut self) -> Result<Self, String> {
        if self.version != CODEX_DEFAULT_ENVIRONMENT_VERSION {
            return Err(format!(
                "default_environment.version must be {}",
                CODEX_DEFAULT_ENVIRONMENT_VERSION
            ));
        }
        self.cwd = normalize_virtual_path(&self.cwd, "default_environment.cwd")?;
        if self.workspace_roots.is_empty()
            || self.workspace_roots.len() > MAX_CODEX_ENVIRONMENT_ROOTS
        {
            return Err(format!(
                "default_environment.workspace_roots must contain 1-{MAX_CODEX_ENVIRONMENT_ROOTS} \
                 paths"
            ));
        }
        let mut seen = BTreeSet::new();
        self.workspace_roots = self
            .workspace_roots
            .into_iter()
            .map(|root| normalize_virtual_path(&root, "default_environment.workspace_roots"))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .filter(|root| seen.insert(root.clone()))
            .collect();
        if !self
            .workspace_roots
            .iter()
            .any(|root| virtual_path_contains(root, &self.cwd))
        {
            return Err("default_environment.cwd must be inside one of \
                        default_environment.workspace_roots"
                .to_string());
        }
        self.shell = self.shell.trim().to_string();
        if self.shell.is_empty()
            || self.shell.len() > MAX_CODEX_ENVIRONMENT_SHELL_BYTES
            || !self
                .shell
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '+' | '.'))
        {
            return Err(
                "default_environment.shell must be a 1-64 byte portable shell name".to_string()
            );
        }
        let timezone = self.timezone.trim();
        if timezone.is_empty() || timezone.len() > MAX_CODEX_ENVIRONMENT_TIMEZONE_BYTES {
            return Err("default_environment.timezone is too long or empty".to_string());
        }
        self.timezone = Tz::from_str(timezone)
            .map_err(|_| "default_environment.timezone must be a valid IANA timezone".to_string())?
            .to_string();
        Ok(self)
    }

    /// Validate an already normalized persisted environment.
    pub fn validate(&self) -> Result<(), String> {
        let normalized = self.clone().normalized()?;
        if normalized != *self {
            return Err("default_environment must use normalized values".to_string());
        }
        Ok(())
    }

    /// Resolve the date visible to the model at one request timestamp.
    pub fn current_date_at(&self, now: SystemTime) -> Result<String, String> {
        let timezone = Tz::from_str(&self.timezone).map_err(|_| {
            "default_environment.timezone must be a valid IANA timezone".to_string()
        })?;
        let now: DateTime<Utc> = now.into();
        Ok(now.with_timezone(&timezone).format("%Y-%m-%d").to_string())
    }
}

fn normalize_virtual_path(raw: &str, field: &str) -> Result<String, String> {
    let value = raw.trim();
    if value.is_empty()
        || value.len() > MAX_CODEX_ENVIRONMENT_PATH_BYTES
        || !value.starts_with('/')
        || value.chars().any(char::is_control)
    {
        return Err(format!(
            "{field} must be an absolute virtual POSIX path up to \
             {MAX_CODEX_ENVIRONMENT_PATH_BYTES} bytes"
        ));
    }
    let path = Path::new(value);
    if path.components().any(|component| {
        matches!(component, Component::CurDir | Component::ParentDir | Component::Prefix(_))
    }) {
        return Err(format!("{field} must not contain dot or parent components"));
    }
    let normalized = path
        .components()
        .filter_map(|component| match component {
            Component::Normal(value) => value.to_str(),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/");
    if normalized.is_empty() {
        return Err(format!("{field} must not be the filesystem root"));
    }
    Ok(format!("/{normalized}"))
}

fn virtual_path_contains(root: &str, path: &str) -> bool {
    path == root
        || path
            .strip_prefix(root)
            .is_some_and(|suffix| suffix.starts_with('/'))
}

/// Subscription validity from the last upstream ID-token snapshot.
/// These are entitlement dates, not a billing schedule or token expiry.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CodexSubscription {
    /// Current entitlement start, in Unix milliseconds.
    pub active_start: Option<i64>,
    /// Current entitlement end, in Unix milliseconds; does not imply
    /// auto-renewal.
    pub active_until: Option<i64>,
    /// When the upstream last checked the subscription, in Unix milliseconds.
    pub last_checked_at: Option<i64>,
}

/// Admin-facing Codex account summary.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AdminCodexAccount {
    /// Account display name.
    pub name: String,
    /// Persistent Codex installation identity used for every upstream request.
    pub installation_id: String,
    /// Runtime status.
    pub status: String,
    /// Upstream account id.
    pub account_id: Option<String>,
    /// Upstream account email, visible only to internal admin views.
    #[serde(default)]
    pub email: Option<String>,
    /// Upstream plan type, when known.
    pub plan_type: Option<String>,
    /// Manual routing tier override used for weighted auto routing.
    pub route_weight_tier: String,
    /// Primary rate-limit remaining percentage, when known.
    pub primary_remaining_percent: Option<f64>,
    /// Secondary rate-limit remaining percentage, when known.
    pub secondary_remaining_percent: Option<f64>,
    /// Available rate-limit reset credits when known.
    pub rate_limit_reset_credits_available: Option<i64>,
    /// Whether low remaining rate-limit capacity may automatically consume a
    /// reset credit.
    #[serde(default)]
    pub auto_reset_rate_limit_enabled: bool,
    /// Remaining percentage below which automatic reset-credit use is allowed.
    #[serde(default = "default_codex_auto_reset_rate_limit_threshold_percent")]
    pub auto_reset_rate_limit_threshold_percent: u64,
    /// Whether GPT-5.3 Codex is mapped to Spark for this account.
    pub map_gpt53_codex_to_spark: bool,
    /// Whether this account may participate in automatic auth refresh.
    pub auto_refresh_enabled: bool,
    /// Account-owned fallback environment for requests without native context.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_environment: Option<CodexDefaultEnvironment>,
    /// Per-account root-session admission with child-first subagent mounts.
    #[serde(default)]
    pub session_capacity: super::CodexSessionCapacityConfig,
    /// Per-account request concurrency cap.
    pub request_max_concurrency: Option<u64>,
    /// Per-account request pacing interval.
    pub request_min_start_interval_ms: Option<u64>,
    /// Rolling request starts allowed per minute for this upstream account.
    #[serde(default = "default_codex_account_rpm_limit")]
    pub request_rpm_limit: u64,
    /// Whether this account may serve Codex fast/priority requests.
    #[serde(default)]
    pub codex_fast_enabled: bool,
    /// Whether this account may serve Codex image generation/edit requests.
    #[serde(default)]
    pub codex_image_generation_enabled: bool,
    /// Per-account Codex image generation/edit concurrency cap.
    #[serde(default = "default_codex_image_generation_max_concurrency")]
    pub codex_image_generation_max_concurrency: u64,
    /// Proxy selection mode.
    pub proxy_mode: String,
    /// Fixed proxy config id when proxy mode is fixed.
    pub proxy_config_id: Option<String>,
    /// Effective proxy source.
    pub effective_proxy_source: String,
    /// Effective proxy URL.
    pub effective_proxy_url: Option<String>,
    /// Effective proxy config name.
    pub effective_proxy_config_name: Option<String>,
    /// Last auth refresh timestamp.
    pub last_refresh: Option<i64>,
    /// Current access token expiry timestamp in Unix milliseconds.
    pub access_token_expires_at: Option<i64>,
    /// Last auth refresh error, if any.
    pub auth_refresh_error_message: Option<String>,
    /// Last usage refresh attempt timestamp.
    pub last_usage_checked_at: Option<i64>,
    /// Last successful usage refresh timestamp.
    pub last_usage_success_at: Option<i64>,
    /// Last usage refresh error.
    pub usage_error_message: Option<String>,
    /// Last successfully captured quota windows, retained while disabled.
    #[serde(default)]
    pub rate_limit_buckets: Vec<super::CodexRateLimitBucket>,
    /// Subscription validity captured in the persisted upstream ID token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription: Option<super::CodexSubscription>,
}

/// Page of admin Codex accounts.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AdminCodexAccountsPage {
    /// Page rows.
    pub accounts: Vec<AdminCodexAccount>,
    /// Full aggregate over all Codex accounts.
    pub summary: AdminAccountsSummary,
    /// Total rows matching the query before pagination.
    pub total: usize,
    /// Page limit.
    pub limit: usize,
    /// Page offset.
    pub offset: usize,
    /// Whether another page is available.
    pub has_more: bool,
}

/// Full aggregate for admin account inventories.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct AdminAccountsSummary {
    /// Total account rows.
    pub total: usize,
    /// Active account count.
    pub active_count: usize,
    /// Disabled account count.
    pub disabled_count: usize,
    /// Unavailable account count.
    pub unavailable_count: usize,
}

/// Admin Codex account list query shared by paginated inventory screens.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AdminCodexAccountPageQuery {
    /// Optional case-insensitive search query.
    pub search: Option<String>,
    /// Whether disabled rows should be excluded.
    pub active_only: bool,
    /// Whether only unhealthy rows should be returned.
    pub unhealthy_only: bool,
    /// Sort mode applied before pagination.
    pub sort: AdminCodexAccountSortMode,
}

/// Supported admin Codex account list sort modes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AdminCodexAccountSortMode {
    /// Default created-at descending order.
    #[default]
    Newest,
    /// Primary remaining percentage ascending.
    PrimaryAsc,
    /// Primary remaining percentage descending.
    PrimaryDesc,
    /// Secondary remaining percentage ascending.
    SecondaryAsc,
    /// Secondary remaining percentage descending.
    SecondaryDesc,
}

pub fn summarize_admin_accounts(accounts: &[AdminCodexAccount]) -> AdminAccountsSummary {
    let mut summary = AdminAccountsSummary::default();
    for account in accounts {
        summary.total += 1;
        match account.status.as_str() {
            KEY_STATUS_ACTIVE => summary.active_count += 1,
            KEY_STATUS_DISABLED => summary.disabled_count += 1,
            "unavailable" => summary.unavailable_count += 1,
            _ => {},
        }
    }
    summary
}

fn admin_codex_account_matches_query(
    account: &AdminCodexAccount,
    query: &AdminCodexAccountPageQuery,
) -> bool {
    if query.active_only && account.status == KEY_STATUS_DISABLED {
        return false;
    }
    if query.unhealthy_only
        && account.status != KEY_STATUS_DISABLED
        && account.auth_refresh_error_message.is_none()
        && account.usage_error_message.is_none()
    {
        return false;
    }
    let Some(search) = query
        .search
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return true;
    };
    let search = search.to_ascii_lowercase();
    account.name.to_ascii_lowercase().contains(&search)
        || account
            .installation_id
            .to_ascii_lowercase()
            .contains(&search)
        || account.status.to_ascii_lowercase().contains(&search)
        || account
            .plan_type
            .as_deref()
            .unwrap_or("")
            .to_ascii_lowercase()
            .contains(&search)
        || account
            .account_id
            .as_deref()
            .unwrap_or("")
            .to_ascii_lowercase()
            .contains(&search)
        || account
            .email
            .as_deref()
            .unwrap_or("")
            .to_ascii_lowercase()
            .contains(&search)
        || account
            .route_weight_tier
            .to_ascii_lowercase()
            .contains(&search)
}

fn codex_account_primary_pct(account: &AdminCodexAccount) -> f64 {
    account.primary_remaining_percent.unwrap_or(100.0)
}

fn codex_account_secondary_pct(account: &AdminCodexAccount) -> f64 {
    account.secondary_remaining_percent.unwrap_or(100.0)
}

pub fn apply_admin_codex_account_query(
    accounts: &mut Vec<AdminCodexAccount>,
    query: &AdminCodexAccountPageQuery,
) {
    accounts.retain(|account| admin_codex_account_matches_query(account, query));
    match query.sort {
        AdminCodexAccountSortMode::Newest => {},
        AdminCodexAccountSortMode::PrimaryAsc => accounts.sort_by(|a, b| {
            codex_account_primary_pct(a)
                .partial_cmp(&codex_account_primary_pct(b))
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| b.name.cmp(&a.name))
        }),
        AdminCodexAccountSortMode::PrimaryDesc => accounts.sort_by(|a, b| {
            codex_account_primary_pct(b)
                .partial_cmp(&codex_account_primary_pct(a))
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| b.name.cmp(&a.name))
        }),
        AdminCodexAccountSortMode::SecondaryAsc => accounts.sort_by(|a, b| {
            codex_account_secondary_pct(a)
                .partial_cmp(&codex_account_secondary_pct(b))
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| b.name.cmp(&a.name))
        }),
        AdminCodexAccountSortMode::SecondaryDesc => accounts.sort_by(|a, b| {
            codex_account_secondary_pct(b)
                .partial_cmp(&codex_account_secondary_pct(a))
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| b.name.cmp(&a.name))
        }),
    }
}

/// Minimal Codex account projection used by background status refresh.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexStatusRefreshTarget {
    /// Account display name.
    pub name: String,
    /// Runtime status.
    pub status: String,
    /// Whether a fresh low-quota result may automatically consume a reset
    /// credit.
    pub auto_reset_rate_limit_enabled: bool,
    /// Remaining percentage below which automatic reset-credit use is allowed.
    pub auto_reset_rate_limit_threshold_percent: u64,
}

/// New imported Codex account row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewAdminCodexAccount {
    /// Account display name.
    pub name: String,
    /// Initial persistent Codex installation identity.
    pub installation_id: String,
    /// Upstream account id.
    pub account_id: Option<String>,
    /// Persisted auth JSON.
    pub auth_json: String,
    /// Whether GPT-5.3 Codex is mapped to Spark for this account.
    pub map_gpt53_codex_to_spark: bool,
    /// Whether this account may participate in automatic auth refresh.
    pub auto_refresh_enabled: bool,
    /// Manual routing tier override used for weighted auto routing.
    pub route_weight_tier: Option<String>,
    /// Initial account-owned fallback environment.
    pub default_environment: CodexDefaultEnvironment,
    /// Creation timestamp.
    pub created_at_ms: i64,
}

/// Patch for one Codex account.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AdminCodexAccountPatch {
    /// Replacement persistent Codex installation identity.
    pub installation_id: Option<String>,
    /// New runtime status.
    pub status: Option<String>,
    /// New GPT-5.3 Codex Spark mapping toggle.
    pub map_gpt53_codex_to_spark: Option<bool>,
    /// New automatic auth refresh toggle.
    pub auto_refresh_enabled: Option<bool>,
    /// Replacement account-owned fallback environment, or `None` to clear it.
    pub default_environment: Option<Option<CodexDefaultEnvironment>>,
    /// New automatic rate-limit reset-credit toggle.
    pub auto_reset_rate_limit_enabled: Option<bool>,
    /// New automatic reset-credit remaining percentage threshold.
    pub auto_reset_rate_limit_threshold_percent: Option<u64>,
    /// New routing weight tier override.
    pub route_weight_tier: Option<String>,
    /// New proxy selection mode.
    pub proxy_mode: Option<String>,
    /// New proxy config id.
    pub proxy_config_id: Option<Option<String>>,
    /// New per-account request concurrency cap.
    pub request_max_concurrency: Option<Option<u64>>,
    /// New per-account request pacing interval.
    pub request_min_start_interval_ms: Option<Option<u64>>,
    /// New rolling request starts per minute for this upstream account.
    pub request_rpm_limit: Option<u64>,
    /// Replacement session admission policy.
    pub session_capacity: Option<super::CodexSessionCapacityConfig>,
    /// New Codex fast/priority account toggle.
    pub codex_fast_enabled: Option<bool>,
    /// New Codex image generation/edit account toggle.
    pub codex_image_generation_enabled: Option<bool>,
    /// New per-account Codex image generation/edit concurrency cap.
    pub codex_image_generation_max_concurrency: Option<u64>,
    /// Update timestamp.
    pub updated_at_ms: i64,
}

const fn default_codex_image_generation_max_concurrency() -> u64 {
    super::DEFAULT_CODEX_IMAGE_GENERATION_MAX_CONCURRENCY
}

const fn default_codex_account_rpm_limit() -> u64 {
    super::DEFAULT_CODEX_ACCOUNT_RPM_LIMIT
}

const fn default_codex_auto_reset_rate_limit_threshold_percent() -> u64 {
    super::DEFAULT_CODEX_AUTO_RESET_RATE_LIMIT_THRESHOLD_PERCENT
}

/// Admin-facing summary for one Codex batch import job.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AdminCodexImportJobSummary {
    /// Batch job id.
    pub job_id: String,
    /// Provider type.
    pub provider_type: String,
    /// Import source type.
    pub source_type: String,
    /// Whether refresh validation runs before import.
    pub validate_before_import: bool,
    /// Current batch status.
    pub status: String,
    /// Total queued item count.
    pub total_count: usize,
    /// Number of terminal items.
    pub completed_count: usize,
    /// Number of imported items.
    pub succeeded_count: usize,
    /// Number of skipped items.
    pub skipped_count: usize,
    /// Number of failed/conflict items.
    pub failed_count: usize,
    /// Batch-level failure reason when the worker aborts early.
    pub batch_error_message: Option<String>,
    /// Creation timestamp.
    pub created_at_ms: i64,
    /// Last update timestamp.
    pub updated_at_ms: i64,
    /// Finish timestamp once terminal.
    pub finished_at_ms: Option<i64>,
}

/// Admin-facing result row for one Codex batch import item.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AdminCodexImportJobItem {
    /// Zero-based item index within the batch.
    pub item_index: usize,
    /// Requested account name.
    pub requested_name: String,
    /// Requested upstream account id when present.
    pub requested_account_id: Option<String>,
    /// Current item status.
    pub status: String,
    /// Terminal error message when the item fails.
    pub error_message: Option<String>,
    /// Imported account name when successful.
    pub imported_account_name: Option<String>,
    /// Final upstream account id after validation/import.
    pub final_account_id: Option<String>,
    /// Validation timestamp when refresh validation succeeds.
    pub validated_at_ms: Option<i64>,
    /// Import timestamp when the account row is created.
    pub imported_at_ms: Option<i64>,
}

/// Full admin-facing detail for one Codex batch import job.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AdminCodexImportJobDetail {
    /// Job summary row.
    pub summary: AdminCodexImportJobSummary,
    /// Per-item states ordered by item index.
    pub items: Vec<AdminCodexImportJobItem>,
}

/// New batch import job persisted before background execution starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewAdminCodexImportJob {
    /// Batch job id.
    pub job_id: String,
    /// Provider type.
    pub provider_type: String,
    /// Import source type.
    pub source_type: String,
    /// Whether refresh validation runs before import.
    pub validate_before_import: bool,
    /// Submitted items.
    pub items: Vec<NewAdminCodexImportJobItem>,
    /// Creation timestamp.
    pub created_at_ms: i64,
}

/// One submitted item persisted as part of a new batch import job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewAdminCodexImportJobItem {
    /// Requested account name.
    pub requested_name: String,
    /// Requested upstream account id when present.
    pub requested_account_id: Option<String>,
    /// Stored raw auth JSON for background processing.
    pub raw_auth_json: String,
}

/// Terminal update written after processing one batch import item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdminCodexImportJobItemResult {
    /// Zero-based item index within the batch.
    pub item_index: usize,
    /// Terminal item status.
    pub status: String,
    /// Terminal error message when the item fails.
    pub error_message: Option<String>,
    /// Imported account name when successful.
    pub imported_account_name: Option<String>,
    /// Final upstream account id after validation/import.
    pub final_account_id: Option<String>,
    /// Validation timestamp when refresh validation succeeds.
    pub validated_at_ms: Option<i64>,
    /// Import timestamp when the account row is created.
    pub imported_at_ms: Option<i64>,
    /// Completed-item counter increment.
    pub completed_delta: usize,
    /// Imported-item counter increment.
    pub succeeded_delta: usize,
    /// Skipped-item counter increment.
    pub skipped_delta: usize,
    /// Failed/conflict-item counter increment.
    pub failed_delta: usize,
    /// Last update timestamp.
    pub updated_at_ms: i64,
}


#[cfg(test)]
mod tests {

    fn sample_admin_codex_account(
        name: &str,
        status: &str,
        plan_type: Option<&str>,
        primary_remaining_percent: Option<f64>,
        auth_refresh_error_message: Option<&str>,
    ) -> super::AdminCodexAccount {
        super::AdminCodexAccount {
            rate_limit_buckets: Vec::new(),
            subscription: None,
            name: name.to_string(),
            installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".to_string(),
            status: status.to_string(),
            account_id: Some(format!("acct-{name}")),
            email: Some(format!("{name}@example.com")),
            plan_type: plan_type.map(str::to_string),
            route_weight_tier: "auto".to_string(),
            primary_remaining_percent,
            secondary_remaining_percent: None,
            rate_limit_reset_credits_available: None,
            auto_reset_rate_limit_enabled: false,
            auto_reset_rate_limit_threshold_percent:
                super::default_codex_auto_reset_rate_limit_threshold_percent(),
            map_gpt53_codex_to_spark: false,
            auto_refresh_enabled: true,
            default_environment: None,
            session_capacity: Default::default(),
            request_max_concurrency: None,
            request_rpm_limit: super::default_codex_account_rpm_limit(),
            request_min_start_interval_ms: None,
            codex_fast_enabled: false,
            codex_image_generation_enabled: false,
            codex_image_generation_max_concurrency:
                super::default_codex_image_generation_max_concurrency(),
            proxy_mode: "inherit".to_string(),
            proxy_config_id: None,
            effective_proxy_source: "binding".to_string(),
            effective_proxy_url: None,
            effective_proxy_config_name: None,
            last_refresh: None,
            access_token_expires_at: None,
            auth_refresh_error_message: auth_refresh_error_message.map(str::to_string),
            last_usage_checked_at: None,
            last_usage_success_at: None,
            usage_error_message: None,
        }
    }

    #[test]
    fn admin_codex_account_query_supports_search_sort_and_unhealthy_filters() {
        let mut accounts = vec![
            sample_admin_codex_account("codex-new", "active", Some("Pro"), Some(70.0), None),
            sample_admin_codex_account("codex-mid", "disabled", None, None, None),
            sample_admin_codex_account(
                "codex-old",
                "active",
                Some("Plus"),
                Some(20.0),
                Some("refresh failed"),
            ),
        ];

        super::apply_admin_codex_account_query(&mut accounts, &super::AdminCodexAccountPageQuery {
            sort: super::AdminCodexAccountSortMode::PrimaryAsc,
            ..super::AdminCodexAccountPageQuery::default()
        });
        assert_eq!(
            accounts
                .iter()
                .map(|account| account.name.as_str())
                .collect::<Vec<_>>(),
            ["codex-old", "codex-new", "codex-mid"]
        );

        let mut searched = vec![
            sample_admin_codex_account("codex-new", "active", Some("Pro"), Some(70.0), None),
            sample_admin_codex_account(
                "codex-old",
                "active",
                Some("Plus"),
                Some(20.0),
                Some("refresh failed"),
            ),
        ];
        super::apply_admin_codex_account_query(&mut searched, &super::AdminCodexAccountPageQuery {
            search: Some("plus".to_string()),
            ..super::AdminCodexAccountPageQuery::default()
        });
        assert_eq!(searched.len(), 1);
        assert_eq!(searched[0].name, "codex-old");

        let mut searched_email = vec![
            sample_admin_codex_account("codex-new", "active", Some("Pro"), Some(70.0), None),
            sample_admin_codex_account("codex-old", "active", Some("Plus"), Some(20.0), None),
        ];
        super::apply_admin_codex_account_query(
            &mut searched_email,
            &super::AdminCodexAccountPageQuery {
                search: Some("codex-new@example.com".to_string()),
                ..super::AdminCodexAccountPageQuery::default()
            },
        );
        assert_eq!(searched_email.len(), 1);
        assert_eq!(searched_email[0].name, "codex-new");

        let mut unhealthy = vec![
            sample_admin_codex_account("codex-new", "active", Some("Pro"), Some(70.0), None),
            sample_admin_codex_account("codex-mid", "disabled", None, None, None),
            sample_admin_codex_account(
                "codex-old",
                "active",
                Some("Plus"),
                Some(20.0),
                Some("refresh failed"),
            ),
        ];
        super::apply_admin_codex_account_query(
            &mut unhealthy,
            &super::AdminCodexAccountPageQuery {
                unhealthy_only: true,
                ..super::AdminCodexAccountPageQuery::default()
            },
        );
        assert_eq!(
            unhealthy
                .iter()
                .map(|account| account.name.as_str())
                .collect::<Vec<_>>(),
            ["codex-mid", "codex-old"]
        );
    }

    #[test]
    fn default_environment_normalizes_virtual_paths_and_dates() {
        use std::time::{Duration, UNIX_EPOCH};

        let environment = super::CodexDefaultEnvironment {
            version: super::CODEX_DEFAULT_ENVIRONMENT_VERSION,
            cwd: " /workspace/ws-a1/source/ ".to_string(),
            workspace_roots: vec!["/workspace/ws-a1/".to_string(), "/workspace/ws-a1".to_string()],
            shell: " bash ".to_string(),
            timezone: "Asia/Singapore".to_string(),
        }
        .normalized()
        .expect("environment should normalize");

        assert_eq!(environment.cwd, "/workspace/ws-a1/source");
        assert_eq!(environment.workspace_roots, ["/workspace/ws-a1"]);
        assert_eq!(environment.shell, "bash");
        assert_eq!(
            environment
                .current_date_at(UNIX_EPOCH + Duration::from_secs(1_704_067_200))
                .expect("timezone date"),
            "2024-01-01"
        );
    }

    #[test]
    fn default_environment_rejects_escape_and_unknown_timezone() {
        let escaped = super::CodexDefaultEnvironment {
            version: super::CODEX_DEFAULT_ENVIRONMENT_VERSION,
            cwd: "/workspace/ws-a1/../secret".to_string(),
            workspace_roots: vec!["/workspace/ws-a1".to_string()],
            shell: "bash".to_string(),
            timezone: "UTC".to_string(),
        };
        assert!(escaped.normalized().is_err());

        let invalid_timezone = super::CodexDefaultEnvironment {
            version: super::CODEX_DEFAULT_ENVIRONMENT_VERSION,
            cwd: "/workspace/ws-a1".to_string(),
            workspace_roots: vec!["/workspace/ws-a1".to_string()],
            shell: "bash".to_string(),
            timezone: "Mars/Olympus".to_string(),
        };
        assert!(invalid_timezone.normalized().is_err());
    }
}
