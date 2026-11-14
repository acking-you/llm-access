//! Provider routing contracts: authenticated key, provider proxy config,
//! Codex/Kiro route + auth-update views, and JWT/auth-error helpers.
//!
//! Request scheduling is two timed stages:
//!
//! 1. **Candidate load** (`resolve_*_route_candidates` / this file's
//!    `*RouteResolveTiming`) — Valkey generation check, snapshot, account
//!    views, optional SQL ≤10 fallback. This is *not* scheduler waiting.
//! 2. **Permit selection** (API crate `route_selection`) — skip cooldown /
//!    terminal-auth accounts, acquire concurrency+RPM, wait or 429. That wait
//!    is `UsageTiming.routing_wait_ms`.
//!
//! A cache stampede waiter never rebuilds the full candidate set. It SQL-
//! filters at most ten currently schedulable accounts and records
//! `route_fallback` on the resolve timing.

use std::collections::BTreeMap;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::kiro_account::{AdminKiroBalanceView, AdminKiroCacheView};
use crate::provider::RouteStrategy;

/// Per-key handling for Codex `service_tier=fast|priority` hints.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CodexFastMode {
    /// Remove fast/priority hints from every request.
    #[default]
    ForceOff,
    /// Add the priority tier when the selected account also permits fast.
    ForceOn,
    /// Preserve the client's tier hint, subject to account-level gating.
    Passthrough,
}

impl CodexFastMode {
    /// Return the persisted wire value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ForceOff => "force_off",
            Self::ForceOn => "force_on",
            Self::Passthrough => "passthrough",
        }
    }

    /// Parse a persisted wire value, defaulting safely to force-off.
    #[must_use]
    pub fn parse(raw: Option<&str>) -> Self {
        match raw.unwrap_or_default() {
            "force_on" => Self::ForceOn,
            "passthrough" => Self::Passthrough,
            _ => Self::ForceOff,
        }
    }

    /// Convert the existing allow-fast toggle without forcing ordinary
    /// requests.
    #[must_use]
    pub const fn from_legacy_enabled(enabled: bool) -> Self {
        if enabled {
            Self::Passthrough
        } else {
            Self::ForceOff
        }
    }

    /// Whether the key itself permits a requested fast tier.
    #[must_use]
    pub const fn allows_requested_tier(self) -> bool {
        !matches!(self, Self::ForceOff)
    }
}

/// Key state used on the hot request path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedKey {
    /// Per-key concurrency cap, independent of account selection.
    pub request_max_concurrency: Option<u64>,
    /// Per-key pacing interval, independent of account selection.
    pub request_min_start_interval_ms: Option<u64>,
    /// Key id.
    pub key_id: String,
    /// Key display name.
    pub key_name: String,
    /// Provider type as snake_case string.
    pub provider_type: String,
    /// Protocol family as snake_case string.
    pub protocol_family: String,
    /// Key status.
    pub status: String,
    /// Billable quota limit.
    pub quota_billable_limit: i64,
    /// Billable usage already consumed.
    pub billable_tokens_used: i64,
    /// Whether this key may activate the Responses Lite wire contract.
    pub codex_responses_lite_enabled: bool,
    /// Remove encrypted replay state before upstream dispatch.
    pub codex_strip_encrypted_content: bool,
    /// Whether every Codex request should retain full request payloads.
    pub codex_full_request_logging_enabled: bool,
    /// Skip account RPM admission and accounting for this Codex key.
    pub codex_account_rpm_exempt: bool,
    /// Whether latest-user-turn Kiro probe review is enabled.
    pub kiro_thinking_guard_enabled: bool,
    /// Enable deterministic native Kiro request budget compaction.
    pub kiro_context_compaction_enabled: bool,
    /// Return synthetic approvals for Claude Code safeguard and legacy
    /// classifier requests.
    pub kiro_claude_auto_approve_enabled: bool,
    /// Prune older images across the complete Kiro request when enabled.
    pub kiro_image_pruning_enabled: bool,
    /// Prefer low live load after Kiro session/cache affinity.
    pub kiro_low_load_routing_enabled: bool,
    /// Whether an AI-reviewed moderation rejection falls back to the global
    /// Cursor-compatible target.
    pub moderation_fallback_enabled: bool,
    /// Per-key managed-provider chain, independent of Codex accounts.
    pub codex_fallback: crate::store::CodexFallbackConfig,
    /// Managed-provider cache estimate in basis points; only fills missing
    /// upstream cache usage.
    pub cursor_cache_hit_rate_bps: u16,
    /// Selected reasoning effort; Each provider applies it according to
    /// `reasoning_mode`.
    pub reasoning_effort: crate::store::KeyReasoningEffort,
    /// How requests use the selected reasoning effort.
    pub reasoning_mode: crate::store::KeyReasoningMode,
}

/// Resolved proxy settings for one upstream provider request.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProviderProxyConfig {
    /// Proxy URL accepted by `reqwest::Proxy`.
    pub proxy_url: String,
    /// Optional proxy username.
    pub proxy_username: Option<String>,
    /// Optional proxy password.
    pub proxy_password: Option<String>,
}

/// Persistent upstream identity owning a file uploaded through one gateway key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodexFileOwner {
    /// Gateway account that performed the upload.
    pub account_name: String,
    /// Upstream workspace/account id, when present.
    pub account_id: Option<String>,
    /// Upstream user identity, independent of token rotation.
    pub principal_id: Option<String>,
}

impl CodexFileOwner {
    /// Capture the identity from hydrated account credentials, never from
    /// client headers.
    pub fn from_route(route: &ProviderCodexRoute) -> Self {
        let auth: Value = serde_json::from_str(&route.auth_json).unwrap_or(Value::Null);
        let account_id = json_string_any(&auth, &["account_id", "accountId"])
            .or_else(|| {
                auth.get("tokens")
                    .and_then(|tokens| json_string_any(tokens, &["account_id", "accountId"]))
            })
            .or_else(|| {
                auth.get("account").and_then(|account| {
                    json_string_any(account, &["id", "account_id", "accountId"])
                })
            });
        Self {
            account_name: route.account_name.clone(),
            account_id,
            principal_id: codex_auth_principal_id(&route.auth_json),
        }
    }

    /// A local account rename or replacement cannot transfer access to an old
    /// file.
    pub fn matches_route(&self, route: &ProviderCodexRoute) -> bool {
        (self.account_id.is_some() || self.principal_id.is_some())
            && *self == Self::from_route(route)
    }
}

/// Resolved Codex account selected for one provider request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderCodexRoute {
    /// Selected account name.
    pub account_name: String,
    /// Stable gateway-managed Codex installation identity for this account.
    pub installation_id: String,
    /// Stable upstream identity used to share RPM state across local aliases.
    pub rpm_identity: String,
    /// Account group id from the key route config at resolution time.
    pub account_group_id_at_event: Option<String>,
    /// Effective route strategy from the key route config at resolution time.
    pub route_strategy_at_event: RouteStrategy,
    /// Persisted auth JSON for the selected account.
    pub auth_json: String,
    /// Whether this account maps public gpt-5.3-codex to Spark upstream.
    pub map_gpt53_codex_to_spark: bool,
    /// Whether this account may participate in automatic auth refresh.
    pub auth_refresh_enabled: bool,
    /// Account-owned fallback environment for requests without native context.
    pub default_environment: Option<super::CodexDefaultEnvironment>,
    /// Per-account root-session admission and bounded subagent overflow.
    pub session_capacity: super::CodexSessionCapacityConfig,
    /// Whether keyword moderation blocks requests for this key route.
    pub moderation_enabled: bool,
    /// Whether Codex fast/priority requests are allowed for this key.
    pub codex_fast_enabled: bool,
    /// How this key handles Codex fast/priority service tiers.
    pub codex_fast_mode: CodexFastMode,
    /// Whether fatal Codex session errors reject repeated requests for the same
    /// key/session before selecting another account.
    pub codex_strict_session_rejection_enabled: bool,
    /// Whether this key is allowed to dispatch Codex image requests through
    /// the standalone image gateway binary.
    pub codex_image_generation_enabled: bool,
    /// Whether this key is allowed to dispatch Codex image requests directly
    /// through the main Codex API service.
    pub codex_image_direct_generation_enabled: bool,
    /// Request concurrency cap configured on this key route.
    pub request_max_concurrency: Option<u64>,
    /// Minimum interval between request starts configured on this key route.
    pub request_min_start_interval_ms: Option<u64>,
    /// Request concurrency cap configured on the selected account.
    pub account_request_max_concurrency: Option<u64>,
    /// Minimum interval between request starts configured on the selected
    /// account.
    pub account_request_min_start_interval_ms: Option<u64>,
    /// Rolling request starts allowed per minute for the selected account.
    pub account_request_rpm_limit: u64,
    /// Whether the selected account allows Codex fast/priority requests.
    pub account_codex_fast_enabled: bool,
    /// Whether the selected account may be used for Codex image requests.
    pub account_codex_image_generation_enabled: bool,
    /// Image request concurrency cap configured on the selected account.
    pub account_codex_image_generation_max_concurrency: u64,
    /// Cached account error message captured from the latest status view.
    pub cached_error_message: Option<String>,
    /// Resolved proxy settings for this upstream request.
    pub proxy: Option<ProviderProxyConfig>,
}

impl ProviderCodexRoute {
    /// Whether this request may keep a fast/priority service tier.
    ///
    /// Fast routing costs extra upstream usage, so the key and the selected
    /// account must both opt in. Either side being disabled strips the tier.
    pub const fn codex_fast_allowed(&self) -> bool {
        self.codex_fast_mode.allows_requested_tier() && self.account_codex_fast_enabled
    }
}

/// Refreshed Codex account credential fields persisted by the provider runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderCodexAuthUpdate {
    /// Account name.
    pub account_name: String,
    /// Credential observed before the upstream call; prevents a late refresh
    /// from undoing an operator's replacement or logout.
    pub expected_auth_json: String,
    /// Refreshed auth payload JSON.
    pub auth_json: String,
    /// Upstream account id when known.
    pub account_id: Option<String>,
    /// Runtime status after refresh.
    pub status: String,
    /// Last refresh or runtime error.
    pub last_error: Option<String>,
    /// Refresh timestamp.
    pub refreshed_at_ms: i64,
}

/// Whether a Codex auth error is terminal and should immediately block
/// request routing for that account until credentials are refreshed.
pub fn is_terminal_codex_auth_error(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    message.contains("refresh_token_invalidated")
        || message.contains("refresh token has been invalidated")
        || message.contains("refresh_token_reused")
        || message.contains("refresh token has already been used")
        || ((message.contains("codex refresh token returned 401")
            || message.contains("codex refresh token returned 403"))
            && message.contains("invalid_request_error"))
        || ((message.contains("codex request returned 401")
            || message.contains("codex request returned 403"))
            && message.contains("after forced refresh"))
        || message.contains("codex auth refresh disabled and current access token expired")
}

/// Decode the JWT `exp` claim from one access token into Unix milliseconds.
pub fn jwt_expiry_unix_ms(token: &str) -> Option<i64> {
    let value = jwt_payload_json(token)?;
    let exp_seconds = value.get("exp")?.as_i64()?;
    exp_seconds.checked_mul(1000)
}

/// Extract the most convincing upstream Codex principal identifier from one
/// persisted auth JSON payload. Prefer the OIDC `sub` claim and fall back to
/// nested OpenAI user-id claims when a subject claim is unavailable.
pub fn codex_auth_principal_id(auth_json: &str) -> Option<String> {
    let value: Value = serde_json::from_str(auth_json).ok()?;
    let id_token = json_string_any(&value, &["id_token", "idToken"]).or_else(|| {
        value
            .get("tokens")
            .and_then(|tokens| json_string_any(tokens, &["id_token", "idToken"]))
    });
    let access_token = json_string_any(&value, &["access_token", "accessToken"]).or_else(|| {
        value
            .get("tokens")
            .and_then(|tokens| json_string_any(tokens, &["access_token", "accessToken"]))
    });
    id_token
        .as_deref()
        .and_then(codex_token_principal_id)
        .or_else(|| access_token.as_deref().and_then(codex_token_principal_id))
}

/// Extract the current Codex access token expiry timestamp from persisted auth
/// JSON when it is available.
pub fn codex_auth_access_token_expires_at_ms(auth_json: &str) -> Option<i64> {
    let value: Value = serde_json::from_str(auth_json).ok()?;
    let access_token = json_string_any(&value, &["access_token", "accessToken"]).or_else(|| {
        value
            .get("tokens")
            .and_then(|tokens| json_string_any(tokens, &["access_token", "accessToken"]))
    })?;
    codex_access_token_expires_at_ms(Some(access_token.as_str()))
}

/// Decode the JWT expiry from a Codex access token string.
pub fn codex_access_token_expires_at_ms(access_token: Option<&str>) -> Option<i64> {
    let access_token = access_token
        .map(str::trim)
        .filter(|value| !value.is_empty())?;
    jwt_expiry_unix_ms(access_token)
}

fn json_string_any(value: &Value, fields: &[&str]) -> Option<String> {
    fields
        .iter()
        .find_map(|field| value.get(*field).and_then(Value::as_str))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
}

/// Read subscription validity from a persisted Codex auth bundle.
pub fn codex_auth_subscription(auth_json: &str) -> Option<super::CodexSubscription> {
    let value: Value = serde_json::from_str(auth_json).ok()?;
    let token = json_string_any(&value, &["id_token", "idToken"]).or_else(|| {
        value
            .get("tokens")
            .and_then(|tokens| json_string_any(tokens, &["id_token", "idToken"]))
    })?;
    codex_id_token_subscription(&token)
}

/// Decode upstream subscription claims without treating the JWT expiry as a
/// subscription renewal date. Decoding provides display metadata only.
pub fn codex_id_token_subscription(token: &str) -> Option<super::CodexSubscription> {
    let payload = jwt_payload_json(token)?;
    let claims = jwt_auth_claims(&payload)?;
    let timestamp = |name| {
        chrono::DateTime::parse_from_rfc3339(claims.get(name)?.as_str()?)
            .ok()
            .map(|value| value.timestamp_millis())
    };
    let subscription = super::CodexSubscription {
        active_start: timestamp("chatgpt_subscription_active_start"),
        active_until: timestamp("chatgpt_subscription_active_until"),
        last_checked_at: timestamp("chatgpt_subscription_last_checked"),
    };
    (subscription.active_start.is_some()
        || subscription.active_until.is_some()
        || subscription.last_checked_at.is_some())
    .then_some(subscription)
}

fn codex_token_principal_id(token: &str) -> Option<String> {
    let value = jwt_payload_json(token)?;
    json_string_any(&value, &["sub"]).or_else(|| {
        jwt_auth_claims(&value)
            .and_then(|auth| json_string_any(auth, &["user_id", "chatgpt_user_id"]))
    })
}

fn jwt_auth_claims(value: &Value) -> Option<&Value> {
    value
        .get("https://api.openai.com/auth")
        .or_else(|| value.get("https://chatgpt.com"))
}

fn jwt_payload_json(token: &str) -> Option<Value> {
    let payload = token.split('.').nth(1)?;
    let decoded = URL_SAFE_NO_PAD.decode(payload.as_bytes()).ok()?;
    serde_json::from_slice(&decoded).ok()
}

/// Wall-clock breakdown for one `resolve_kiro_route_candidates` call.
///
/// This is request-path candidate *loading*, not scheduler waiting. Scheduler
/// wait remains `UsageTiming.routing_wait_ms`.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct KiroRouteResolveTiming {
    /// End-to-end candidate resolve time in milliseconds.
    pub total_ms: i64,
    /// End-to-end candidate resolve time in microseconds. New request paths
    /// populate this because an in-memory lookup commonly rounds to `0 ms`.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub total_us: u64,
    /// Time spent reading dispatch generation from the request cache.
    pub generation_ms: i64,
    /// Time spent loading the key request snapshot, including cache rebuild.
    pub snapshot_ms: i64,
    /// Whether the request snapshot was served from a generation-matched cache
    /// hit.
    pub snapshot_cache_hit: bool,
    /// Time spent on the snapshot cache GET.
    pub snapshot_cache_get_ms: i64,
    /// Time spent rebuilding the snapshot from Postgres.
    pub snapshot_rebuild_ms: i64,
    /// Time spent writing the rebuilt snapshot back to the request cache.
    pub snapshot_cache_set_ms: i64,
    /// Time spent waiting for another request to finish the same snapshot
    /// rebuild.
    pub snapshot_coalesce_wait_ms: i64,
    /// Whether this request reused an in-process snapshot rebuild.
    pub snapshot_coalesced: bool,
    /// Time spent loading account views for the selected candidate names.
    pub account_views_ms: i64,
    /// Time spent reading dispatch generation while loading account views.
    pub account_view_generation_ms: i64,
    /// Time spent on the account-view cache MGET.
    pub account_view_mget_ms: i64,
    /// Time spent loading missing account views from Postgres.
    pub account_view_postgres_ms: i64,
    /// Time spent writing missing account views back to the request cache.
    pub account_view_cache_write_ms: i64,
    /// Time spent waiting for another request to fill the same missing views.
    pub account_view_coalesce_wait_ms: i64,
    /// Whether this request reused an in-process account-view rebuild.
    pub account_view_coalesced: bool,
    /// Whether the rebuild wrote every Kiro account view for this generation.
    pub account_view_fill_all: bool,
    /// Number of account names selected by the key snapshot.
    pub account_view_selected_count: u64,
    /// Number of selected account views that missed the generation-matched
    /// cache.
    pub account_view_missing_count: u64,
    /// Number of account views actually returned after cache/Postgres fill.
    pub account_view_loaded_count: u64,
    /// Time spent filtering loaded views into dispatchable routes.
    pub filter_build_ms: i64,
    /// Microsecond form of `filter_build_ms` for local-replica reads.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub filter_build_us: u64,
    /// Number of dispatchable candidate routes after filtering.
    pub candidate_count: u64,
    /// Whether this resolve used the bounded SQL schedulable-account fallback.
    pub route_fallback: bool,
    /// Why the resolve left the cached full-candidate path.
    pub route_fallback_reason: String,
    /// Time spent loading the bounded SQL fallback accounts.
    pub route_fallback_ms: i64,
    /// Number of accounts returned by the SQL fallback.
    pub route_fallback_account_count: u64,
    /// Candidate-load source (`local_memory`, `valkey`, `postgres`, or
    /// `valkey_legacy` on non-API processes).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source: String,
    /// Whether the in-process replica was attached (API always true).
    #[serde(default)]
    pub ready: bool,
    /// Routing-plane epoch at resolve time.
    #[serde(default)]
    pub routing_epoch: u64,
    /// Token-plane epoch at resolve time.
    #[serde(default)]
    pub token_epoch: u64,
    /// Milliseconds since the last successful hydrate.
    #[serde(default)]
    pub routing_lag_ms: i64,
    /// Ordered layer samples for this resolve (`local_memory`, `valkey`,
    /// `postgres`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub layers: Vec<DispatchLayerSample>,
    /// Individual candidate-load passes. Kiro normally records one pass.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub passes: Vec<DispatchResolvePass>,
    /// Last layer that produced the candidate set.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub terminal_layer: String,
}

/// One dispatch-plane hop recorded on the request path.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DispatchLayerSample {
    /// `local_memory`, `valkey`, or `postgres`.
    pub layer: String,
    /// Whether this hop found usable data.
    pub hit: bool,
    /// Time spent in this hop.
    pub ms: i64,
    /// Time spent in this hop at microsecond precision.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub us: Option<u64>,
    /// Keys requested from Valkey, when applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keys_tried: Option<u64>,
    /// Keys that returned a payload, when applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keys_hit: Option<u64>,
    /// Postgres rows loaded, when applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
}

/// One candidate-resolution pass within a request. Keeping passes separate
/// prevents a later warm lookup from hiding an earlier Valkey/Postgres fill.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DispatchResolvePass {
    /// End-to-end pass time at microsecond precision.
    pub total_us: u64,
    /// Ordered cache/database hops.
    pub layers: Vec<DispatchLayerSample>,
    /// Deepest layer that produced usable data.
    pub terminal_layer: String,
}

const fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

impl KiroRouteResolveTiming {
    /// Compact diagnostics object merged into usage `routing_diagnostics_json`.
    pub fn to_diagnostics_json(&self) -> String {
        serde_json::json!({
            "kiro_route_resolve": {
                "total_ms": self.total_ms,
                "total_us": self.total_us,
                "generation_ms": self.generation_ms,
                "snapshot_ms": self.snapshot_ms,
                "snapshot_cache_hit": self.snapshot_cache_hit,
                "snapshot_cache_get_ms": self.snapshot_cache_get_ms,
                "snapshot_rebuild_ms": self.snapshot_rebuild_ms,
                "snapshot_cache_set_ms": self.snapshot_cache_set_ms,
                "snapshot_coalesce_wait_ms": self.snapshot_coalesce_wait_ms,
                "snapshot_coalesced": self.snapshot_coalesced,
                "account_views_ms": self.account_views_ms,
                "account_view_generation_ms": self.account_view_generation_ms,
                "account_view_mget_ms": self.account_view_mget_ms,
                "account_view_postgres_ms": self.account_view_postgres_ms,
                "account_view_cache_write_ms": self.account_view_cache_write_ms,
                "account_view_coalesce_wait_ms": self.account_view_coalesce_wait_ms,
                "account_view_coalesced": self.account_view_coalesced,
                "account_view_fill_all": self.account_view_fill_all,
                "account_view_selected_count": self.account_view_selected_count,
                "account_view_missing_count": self.account_view_missing_count,
                "account_view_loaded_count": self.account_view_loaded_count,
                "filter_build_ms": self.filter_build_ms,
                "filter_build_us": self.filter_build_us,
                "candidate_count": self.candidate_count,
                "route_fallback": self.route_fallback,
                "route_fallback_reason": self.route_fallback_reason,
                "route_fallback_ms": self.route_fallback_ms,
                "route_fallback_account_count": self.route_fallback_account_count,
                "source": self.source,
                "ready": self.ready,
                "routing_epoch": self.routing_epoch,
                "token_epoch": self.token_epoch,
                "routing_lag_ms": self.routing_lag_ms,
                "layers": self.layers,
                "passes": self.passes,
                "terminal_layer": self.terminal_layer,
            }
        })
        .to_string()
    }

    /// Fold a earlier snapshot load (Anthropic pool pre-check) into this
    /// request's measured resolve. A later cache hit must not hide a cold
    /// rebuild that already ran on this same request.
    pub fn merge_snapshot_preamble(&mut self, preamble: &Self) {
        if preamble.snapshot_load_ms() == 0
            && preamble.snapshot_cache_get_ms == 0
            && !preamble.snapshot_coalesced
            && !preamble.route_fallback
        {
            return;
        }
        self.generation_ms = self.generation_ms.saturating_add(preamble.generation_ms);
        self.snapshot_cache_get_ms = self
            .snapshot_cache_get_ms
            .saturating_add(preamble.snapshot_cache_get_ms);
        self.snapshot_rebuild_ms = self
            .snapshot_rebuild_ms
            .saturating_add(preamble.snapshot_rebuild_ms);
        self.snapshot_cache_set_ms = self
            .snapshot_cache_set_ms
            .saturating_add(preamble.snapshot_cache_set_ms);
        self.snapshot_coalesce_wait_ms = self
            .snapshot_coalesce_wait_ms
            .saturating_add(preamble.snapshot_coalesce_wait_ms);
        self.snapshot_ms = self.snapshot_ms.saturating_add(preamble.snapshot_ms);
        self.total_ms = self.total_ms.saturating_add(preamble.snapshot_load_ms());
        if preamble.snapshot_coalesced {
            self.snapshot_coalesced = true;
        }
        if !preamble.snapshot_cache_hit {
            self.snapshot_cache_hit = false;
        }
        if preamble.route_fallback {
            self.route_fallback = true;
            if self.route_fallback_reason.is_empty() {
                self.route_fallback_reason = preamble.route_fallback_reason.clone();
            }
            self.route_fallback_ms = self
                .route_fallback_ms
                .saturating_add(preamble.route_fallback_ms);
            self.route_fallback_account_count = self
                .route_fallback_account_count
                .max(preamble.route_fallback_account_count);
        }
    }

    /// Generation + snapshot + SQL fallback cost from a standalone snapshot
    /// load, such as the Anthropic pool pre-check.
    pub fn snapshot_load_ms(&self) -> i64 {
        self.generation_ms
            .saturating_add(self.snapshot_ms)
            .saturating_add(self.route_fallback_ms)
    }
}

/// Candidate routes plus the load-path timing that produced them.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct KiroRouteResolveReport {
    /// Dispatchable Kiro account candidates for this key.
    pub routes: Vec<ProviderKiroRoute>,
    /// Candidate-load timing for this resolve.
    pub timing: KiroRouteResolveTiming,
}

impl KiroRouteResolveReport {
    /// Wrap already-resolved routes when the caller has no load-path samples.
    pub fn from_routes(routes: Vec<ProviderKiroRoute>) -> Self {
        let candidate_count = routes.len() as u64;
        Self {
            timing: KiroRouteResolveTiming {
                candidate_count,
                ..KiroRouteResolveTiming::default()
            },
            routes,
        }
    }
}

/// Wall-clock breakdown for one Codex candidate-load call.
///
/// This is request-path candidate *loading*, not scheduler waiting.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct CodexRouteResolveTiming {
    /// End-to-end candidate resolve time in milliseconds.
    pub total_ms: i64,
    /// End-to-end candidate resolve time in microseconds.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub total_us: u64,
    /// Number of dispatchable candidate routes after filtering.
    pub candidate_count: u64,
    /// Whether this resolve used the bounded SQL schedulable-account fallback.
    pub route_fallback: bool,
    /// Why the resolve left the cached full-candidate path.
    pub route_fallback_reason: String,
    /// Time spent loading the bounded SQL fallback accounts.
    pub route_fallback_ms: i64,
    /// Number of accounts returned by the SQL fallback.
    pub route_fallback_account_count: u64,
    /// Candidate-load source (`local_memory`, `valkey`, `postgres`, or
    /// `valkey_legacy` on non-API processes).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source: String,
    /// Whether the in-process replica was attached (API always true).
    #[serde(default)]
    pub ready: bool,
    /// Routing-plane epoch at resolve time.
    #[serde(default)]
    pub routing_epoch: u64,
    /// Token-plane epoch at resolve time.
    #[serde(default)]
    pub token_epoch: u64,
    /// Milliseconds since the last successful hydrate.
    #[serde(default)]
    pub routing_lag_ms: i64,
    /// Ordered layer samples for this resolve (`local_memory`, `valkey`,
    /// `postgres`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub layers: Vec<DispatchLayerSample>,
    /// Individual candidate-load passes for this request.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub passes: Vec<DispatchResolvePass>,
    /// Last layer that produced the candidate set.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub terminal_layer: String,
}

impl CodexRouteResolveTiming {
    /// Compact diagnostics object merged into usage `routing_diagnostics_json`.
    pub fn to_diagnostics_json(&self) -> String {
        serde_json::json!({
            "codex_route_resolve": {
                "total_ms": self.total_ms,
                "total_us": self.total_us,
                "candidate_count": self.candidate_count,
                "route_fallback": self.route_fallback,
                "route_fallback_reason": self.route_fallback_reason,
                "route_fallback_ms": self.route_fallback_ms,
                "route_fallback_account_count": self.route_fallback_account_count,
                "source": self.source,
                "ready": self.ready,
                "routing_epoch": self.routing_epoch,
                "token_epoch": self.token_epoch,
                "routing_lag_ms": self.routing_lag_ms,
                "layers": self.layers,
                "passes": self.passes,
                "terminal_layer": self.terminal_layer,
            }
        })
        .to_string()
    }

    /// Add a second Codex candidate-load pass (generic then limit-specific)
    /// so a warmed second call cannot erase the first pass's cost.
    pub fn accumulate(&mut self, other: &Self) {
        self.total_ms = self.total_ms.saturating_add(other.total_ms);
        self.total_us = self.total_us.saturating_add(other.total_us);
        self.candidate_count = other.candidate_count;
        if self.passes.is_empty() && !self.layers.is_empty() {
            self.passes.push(DispatchResolvePass {
                total_us: self.total_us.saturating_sub(other.total_us),
                layers: self.layers.clone(),
                terminal_layer: self.terminal_layer.clone(),
            });
        }
        if other.passes.is_empty() {
            if !other.layers.is_empty() {
                self.passes.push(DispatchResolvePass {
                    total_us: other.total_us,
                    layers: other.layers.clone(),
                    terminal_layer: other.terminal_layer.clone(),
                });
            }
        } else {
            self.passes.extend(other.passes.clone());
        }
        self.layers.extend(other.layers.clone());
        if dispatch_layer_rank(&other.terminal_layer) > dispatch_layer_rank(&self.terminal_layer) {
            self.terminal_layer = other.terminal_layer.clone();
            self.source = other.source.clone();
        }
        if other.route_fallback {
            self.route_fallback = true;
            if !other.route_fallback_reason.is_empty() {
                self.route_fallback_reason = other.route_fallback_reason.clone();
            }
            self.route_fallback_ms = self
                .route_fallback_ms
                .saturating_add(other.route_fallback_ms);
            self.route_fallback_account_count = self
                .route_fallback_account_count
                .max(other.route_fallback_account_count);
        }
    }

    /// Recover a previously recorded Codex resolve from usage diagnostics.
    pub fn from_diagnostics_json(json: &str) -> Option<Self> {
        let value: Value = serde_json::from_str(json).ok()?;
        serde_json::from_value(value.get("codex_route_resolve")?.clone()).ok()
    }
}

fn dispatch_layer_rank(layer: &str) -> u8 {
    match layer {
        "postgres" => 3,
        "valkey" => 2,
        "local_memory" => 1,
        _ => 0,
    }
}

/// Codex candidate routes plus the load-path timing that produced them.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CodexRouteResolveReport {
    /// Dispatchable Codex account candidates for this key.
    pub routes: Vec<ProviderCodexRoute>,
    /// Candidate-load timing for this resolve.
    pub timing: CodexRouteResolveTiming,
}

impl CodexRouteResolveReport {
    /// Wrap already-resolved routes when the caller has no load-path samples.
    pub fn from_routes(routes: Vec<ProviderCodexRoute>) -> Self {
        let candidate_count = routes.len() as u64;
        Self {
            timing: CodexRouteResolveTiming {
                candidate_count,
                ..CodexRouteResolveTiming::default()
            },
            routes,
        }
    }
}

/// Resolved Kiro account selected for one provider request.
#[derive(Debug, Clone, PartialEq)]
pub struct ProviderKiroRoute {
    /// Selected account name.
    pub account_name: String,
    /// Account group id from the key route config at resolution time.
    pub account_group_id_at_event: Option<String>,
    /// Effective route strategy from the key route config at resolution time.
    pub route_strategy_at_event: RouteStrategy,
    /// Persisted auth JSON for the selected account.
    pub auth_json: String,
    /// Scheduler pool this selected account belongs to.
    pub pool_strategy: String,
    /// Profile ARN used by Kiro upstream requests.
    pub profile_arn: Option<String>,
    /// Effective API region used by Kiro upstream requests.
    pub api_region: String,
    /// Deadline for receiving Kiro upstream HTTP response headers.
    pub upstream_headers_timeout_ms: u64,
    /// Maximum silence between token-bearing Kiro response-stream events.
    pub stream_idle_timeout_ms: u64,
    /// Account cooldown for throttling without an upstream retry hint.
    pub rate_limit_cooldown_seconds: u64,
    /// Whether keyword moderation blocks requests for this key route.
    pub moderation_enabled: bool,
    /// Whether public request validation is enabled for this key.
    pub request_validation_enabled: bool,
    /// Whether cache estimation is enabled for this key.
    pub cache_estimation_enabled: bool,
    /// Whether zero-cache successes should retain diagnostic request bodies.
    pub zero_cache_debug_enabled: bool,
    /// Whether all successful Kiro requests should retain full request bodies.
    pub full_request_logging_enabled: bool,
    /// Whether a Kiro Runtime policy refusal may retry once with another model.
    pub policy_fallback_enabled: bool,
    /// Public Kiro model selected for a policy-refusal retry.
    pub policy_fallback_model: String,
    /// Whether public URL image/document sources may be fetched server-side.
    pub remote_media_resolution_enabled: bool,
    /// Whether recent Kiro latency metrics may influence route ordering.
    pub latency_routing_enabled: bool,
    /// Whether latest-user-turn Kiro probe review is enabled.
    pub thinking_guard_enabled: bool,
    /// JSON object mapping public model names to upstream Kiro model names.
    pub model_name_map_json: String,
    /// Exact request-model to preferred account names resolved from key config.
    pub model_group_preferred_account_names: BTreeMap<String, Vec<String>>,
    /// Effective Kiro cache k-model JSON for this key.
    pub cache_kmodels_json: String,
    /// Effective Kiro cache policy JSON for this key.
    pub cache_policy_json: String,
    /// Minimum request-side input tokens before trusting Kiro contextUsage.
    pub context_usage_min_request_tokens: u64,
    /// Proactive auto-compaction trigger in counted input tokens; `0` disables.
    pub compact_trigger_tokens: u64,
    /// Prefix-cache simulation mode.
    pub prefix_cache_mode: String,
    /// Prefix-cache maximum token budget.
    pub prefix_cache_max_tokens: u64,
    /// Prefix-cache entry TTL in seconds.
    pub prefix_cache_entry_ttl_seconds: u64,
    /// Conversation-anchor maximum entries.
    pub conversation_anchor_max_entries: u64,
    /// Conversation-anchor TTL in seconds.
    pub conversation_anchor_ttl_seconds: u64,
    /// Effective Kiro billable multiplier JSON for this key.
    pub billable_model_multipliers_json: String,
    /// Request concurrency cap configured on this key route.
    pub request_max_concurrency: Option<u64>,
    /// Minimum interval between request starts configured on this key route.
    pub request_min_start_interval_ms: Option<u64>,
    /// Preferred scheduler pool configured on this key route.
    pub preferred_pool_strategy: String,
    /// Request concurrency cap configured on the selected account.
    pub account_request_max_concurrency: Option<u64>,
    /// Minimum interval between request starts configured on the selected
    /// account.
    pub account_request_min_start_interval_ms: Option<u64>,
    /// Rolling request starts allowed per minute for this upstream identity.
    pub account_request_rpm_limit: u64,
    /// Resolved proxy settings for this upstream request.
    pub proxy: Option<ProviderProxyConfig>,
    /// Runtime routing identity used for local throttles and cooldowns. This is
    /// the upstream user id when known, otherwise the account name.
    pub routing_identity: String,
    /// Last cached status label for diagnostics and route ordering.
    pub cached_status: Option<String>,
    /// Last cached remaining credits for fairness ordering.
    pub cached_remaining_credits: Option<f64>,
    /// Last cached balance payload for request-time status refreshes.
    pub cached_balance: Option<AdminKiroBalanceView>,
    /// Last cached status metadata for request-time status refreshes.
    pub cached_cache: Option<AdminKiroCacheView>,
    /// Status-refresh interval used when this route updates the cache.
    pub status_refresh_interval_seconds: u64,
    /// Cached-credit floor used before locally blocking this account.
    pub minimum_remaining_credits_before_block: f64,
    /// Admin-calibrated account credit limit used to compute remaining credits.
    pub manual_usage_limit: Option<f64>,
}

/// Refreshed Kiro account credential fields persisted by the provider runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderKiroAuthUpdate {
    /// Account name.
    pub account_name: String,
    /// Refreshed auth payload JSON.
    pub auth_json: String,
    /// Kiro auth method.
    pub auth_method: String,
    /// Upstream account id when known.
    pub account_id: Option<String>,
    /// Kiro profile ARN when known.
    pub profile_arn: Option<String>,
    /// Upstream user id when known.
    pub user_id: Option<String>,
    /// Runtime status after refresh.
    pub status: String,
    /// Last refresh or runtime error.
    pub last_error: Option<String>,
    /// Refresh timestamp.
    pub refreshed_at_ms: i64,
}

impl AuthenticatedKey {
    /// Remaining billable token budget available to this key.
    pub fn remaining_billable(&self) -> i64 {
        self.quota_billable_limit
            .saturating_sub(self.billable_tokens_used)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn codex_route_fixture() -> ProviderCodexRoute {
        ProviderCodexRoute {
            account_name: "account".to_string(),
            installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".to_string(),
            rpm_identity: "account".to_string(),
            account_group_id_at_event: None,
            route_strategy_at_event: RouteStrategy::Auto,
            auth_json: String::new(),
            map_gpt53_codex_to_spark: false,
            auth_refresh_enabled: true,
            default_environment: None,
            session_capacity: Default::default(),
            moderation_enabled: true,
            codex_fast_enabled: false,
            codex_fast_mode: CodexFastMode::ForceOff,
            codex_strict_session_rejection_enabled: false,
            codex_image_generation_enabled: false,
            codex_image_direct_generation_enabled: false,
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            account_request_max_concurrency: None,
            account_request_min_start_interval_ms: None,
            account_request_rpm_limit: super::super::DEFAULT_CODEX_ACCOUNT_RPM_LIMIT,
            account_codex_fast_enabled: false,
            account_codex_image_generation_enabled: false,
            account_codex_image_generation_max_concurrency:
                super::super::DEFAULT_CODEX_IMAGE_GENERATION_MAX_CONCURRENCY,
            cached_error_message: None,
            proxy: None,
        }
    }

    fn test_jwt(payload: serde_json::Value) -> String {
        let encoded = URL_SAFE_NO_PAD
            .encode(serde_json::to_vec(&payload).expect("serialize test jwt payload"));
        format!("header.{encoded}.sig")
    }

    #[test]
    fn codex_fast_needs_both_the_key_and_the_selected_account() {
        let route = |key: bool, account: bool| ProviderCodexRoute {
            codex_fast_enabled: key,
            codex_fast_mode: CodexFastMode::from_legacy_enabled(key),
            account_codex_fast_enabled: account,
            ..codex_route_fixture()
        };
        assert!(route(true, true).codex_fast_allowed());
        assert!(!route(true, false).codex_fast_allowed());
        assert!(!route(false, true).codex_fast_allowed());
        assert!(!route(false, false).codex_fast_allowed());
    }

    #[test]
    fn subscription_snapshot_decodes_entitlement_dates_independently_of_token_expiry() {
        let token = test_jwt(json!({
            "exp": 1900000000,
            "https://api.openai.com/auth": {
                "chatgpt_subscription_active_start": "2026-09-01T08:00:00+08:00",
                "chatgpt_subscription_active_until": "2026-10-01T00:00:00Z",
                "chatgpt_subscription_last_checked": "2026-09-11T00:00:00.123Z"
            }
        }));
        let expected = super::super::CodexSubscription {
            active_start: Some(1788220800000),
            active_until: Some(1790812800000),
            last_checked_at: Some(1789084800123),
        };
        for auth in [json!({"tokens":{"id_token":token}}), json!({"idToken":token})] {
            assert_eq!(codex_auth_subscription(&auth.to_string()), Some(expected.clone()));
        }
        assert_eq!(codex_id_token_subscription(&test_jwt(json!({"exp":1900000000}))), None);
        assert_eq!(
            codex_id_token_subscription(&test_jwt(json!({
                "https://api.openai.com/auth": {
                    "chatgpt_subscription_active_until":"invalid", "chatgpt_subscription_active_start":null
                }
            }))),
            None
        );
        assert_eq!(codex_id_token_subscription("invalid"), None);
    }

    #[test]
    fn codex_auth_principal_id_prefers_id_token_subject_claim() {
        let auth_json = json!({
            "id_token": test_jwt(json!({
                "sub": "subject-from-id-token",
                "https://api.openai.com/auth": {
                    "user_id": "user-from-id-token"
                }
            })),
            "access_token": test_jwt(json!({
                "sub": "subject-from-access-token",
                "https://api.openai.com/auth": {
                    "user_id": "user-from-access-token"
                }
            }))
        })
        .to_string();

        assert_eq!(codex_auth_principal_id(&auth_json).as_deref(), Some("subject-from-id-token"));
    }

    #[test]
    fn codex_auth_principal_id_falls_back_to_nested_user_id() {
        let auth_json = json!({
            "tokens": {
                "accessToken": test_jwt(json!({
                    "https://api.openai.com/auth": {
                        "chatgpt_user_id": "user-from-nested-claim"
                    }
                }))
            }
        })
        .to_string();

        assert_eq!(codex_auth_principal_id(&auth_json).as_deref(), Some("user-from-nested-claim"));
    }

    #[test]
    fn kiro_route_resolve_timing_diagnostics_include_load_path_counts() {
        let timing = KiroRouteResolveTiming {
            total_ms: 51_000,
            account_views_ms: 50_200,
            account_view_cache_write_ms: 48_000,
            account_view_selected_count: 280,
            account_view_missing_count: 280,
            candidate_count: 238,
            ..KiroRouteResolveTiming::default()
        };
        let value: Value =
            serde_json::from_str(&timing.to_diagnostics_json()).expect("diagnostics json");
        assert_eq!(value["kiro_route_resolve"]["total_ms"], 51_000);
        assert_eq!(value["kiro_route_resolve"]["account_view_selected_count"], 280);
        assert_eq!(value["kiro_route_resolve"]["snapshot_cache_hit"], false);
        assert_eq!(value["kiro_route_resolve"]["snapshot_coalesced"], false);
        assert_eq!(value["kiro_route_resolve"]["account_view_coalesced"], false);
        assert_eq!(value["kiro_route_resolve"]["account_view_fill_all"], false);
        assert_eq!(value["kiro_route_resolve"]["route_fallback"], false);
        assert_eq!(value["kiro_route_resolve"]["route_fallback_reason"], "");
        assert_eq!(value["kiro_route_resolve"]["route_fallback_account_count"], 0);
    }

    #[test]
    fn codex_route_resolve_timing_diagnostics_include_fallback() {
        let timing = CodexRouteResolveTiming {
            total_ms: 80,
            candidate_count: 10,
            route_fallback: true,
            route_fallback_reason: "account_view_wait_timeout".to_string(),
            route_fallback_ms: 12,
            route_fallback_account_count: 10,
            ..CodexRouteResolveTiming::default()
        };
        let value: Value =
            serde_json::from_str(&timing.to_diagnostics_json()).expect("diagnostics json");
        assert_eq!(value["codex_route_resolve"]["route_fallback"], true);
        assert_eq!(value["codex_route_resolve"]["route_fallback_account_count"], 10);
    }

    #[test]
    fn merge_snapshot_preamble_keeps_cold_rebuild_after_later_cache_hit() {
        let preamble = KiroRouteResolveTiming {
            generation_ms: 2,
            snapshot_ms: 40,
            snapshot_cache_get_ms: 5,
            snapshot_rebuild_ms: 30,
            snapshot_cache_set_ms: 5,
            snapshot_cache_hit: false,
            route_fallback: true,
            route_fallback_reason: "snapshot_wait_timeout".to_string(),
            route_fallback_ms: 8,
            route_fallback_account_count: 10,
            ..KiroRouteResolveTiming::default()
        };
        let mut later = KiroRouteResolveTiming {
            total_ms: 12,
            generation_ms: 1,
            snapshot_ms: 3,
            snapshot_cache_get_ms: 3,
            snapshot_cache_hit: true,
            candidate_count: 4,
            ..KiroRouteResolveTiming::default()
        };
        later.merge_snapshot_preamble(&preamble);
        assert_eq!(later.generation_ms, 3);
        assert_eq!(later.snapshot_ms, 43);
        assert_eq!(later.snapshot_rebuild_ms, 30);
        assert_eq!(later.total_ms, 62);
        assert!(!later.snapshot_cache_hit);
        assert!(later.route_fallback);
        assert_eq!(later.route_fallback_reason, "snapshot_wait_timeout");
        assert_eq!(later.route_fallback_ms, 8);
        assert_eq!(later.route_fallback_account_count, 10);
    }

    #[test]
    fn merge_snapshot_preamble_ignores_empty_preamble() {
        let mut later = KiroRouteResolveTiming {
            total_ms: 12,
            snapshot_cache_hit: true,
            candidate_count: 4,
            ..KiroRouteResolveTiming::default()
        };
        later.merge_snapshot_preamble(&KiroRouteResolveTiming::default());
        assert_eq!(later.total_ms, 12);
        assert!(later.snapshot_cache_hit);
        assert_eq!(later.candidate_count, 4);
    }

    #[test]
    fn codex_route_resolve_timing_accumulate_keeps_first_pass_cost() {
        let mut first = CodexRouteResolveTiming {
            total_ms: 40,
            total_us: 40_250,
            candidate_count: 8,
            source: "postgres".to_string(),
            terminal_layer: "postgres".to_string(),
            layers: vec![DispatchLayerSample {
                layer: "postgres".to_string(),
                hit: true,
                ms: 40,
                us: Some(40_250),
                ..DispatchLayerSample::default()
            }],
            route_fallback: true,
            route_fallback_reason: "account_view_wait_timeout".to_string(),
            route_fallback_ms: 12,
            route_fallback_account_count: 10,
            ..CodexRouteResolveTiming::default()
        };
        first.accumulate(&CodexRouteResolveTiming {
            total_ms: 5,
            total_us: 5_125,
            candidate_count: 6,
            source: "local_memory".to_string(),
            terminal_layer: "local_memory".to_string(),
            layers: vec![DispatchLayerSample {
                layer: "local_memory".to_string(),
                hit: true,
                ms: 5,
                us: Some(5_125),
                ..DispatchLayerSample::default()
            }],
            ..CodexRouteResolveTiming::default()
        });
        assert_eq!(first.total_ms, 45);
        assert_eq!(first.total_us, 45_375);
        assert_eq!(first.candidate_count, 6);
        assert_eq!(first.terminal_layer, "postgres");
        assert_eq!(first.passes.len(), 2);
        assert_eq!(first.layers.len(), 2);
        assert!(first.route_fallback);
        assert_eq!(first.route_fallback_reason, "account_view_wait_timeout");
        assert_eq!(first.route_fallback_ms, 12);
        let decoded = CodexRouteResolveTiming::from_diagnostics_json(&first.to_diagnostics_json())
            .expect("round-trip diagnostics");
        assert_eq!(decoded, first);
    }
}
