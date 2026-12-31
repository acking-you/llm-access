//! Provider routing contracts: authenticated key, provider proxy config,
//! Kiro route + auth-update views, and JWT/auth-error helpers.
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
    /// Whether managed requests retain full request payloads.
    pub full_request_logging_enabled: bool,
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
    /// Managed pool and custom service routes for a Kiro key.
    pub fallback: crate::store::FallbackConfig,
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







/// Decode the JWT `exp` claim from one access token into Unix milliseconds.
pub fn jwt_expiry_unix_ms(token: &str) -> Option<i64> {
    let value = jwt_payload_json(token)?;
    let exp_seconds = value.get("exp")?.as_i64()?;
    exp_seconds.checked_mul(1000)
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
    /// Routes excluded locally by a credit floor, unavailable balance or 402.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub credit_skipped_count: u64,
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
                "credit_skipped_count": self.credit_skipped_count,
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
    /// Key validation and admission must still run when credit prevents
    /// native dispatch. This sanitized template is never a candidate.
    pub admission_only: Option<Box<ProviderKiroRoute>>,
    /// Candidate-load timing for this resolve.
    pub timing: KiroRouteResolveTiming,
}

impl KiroRouteResolveReport {
    /// Wrap already-resolved routes when the caller has no load-path samples.
    pub fn from_routes(routes: Vec<ProviderKiroRoute>) -> Self {
        let candidate_count = routes.len() as u64;
        Self {
            admission_only: None,
            timing: KiroRouteResolveTiming {
                candidate_count,
                ..KiroRouteResolveTiming::default()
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

/// A missing initial snapshot is allowed only for ordinary traffic with no
/// reserve. A failed refresh or 402 must never be mistaken for a new account.
pub fn kiro_credit_allows_dispatch(
    status: Option<&str>,
    remaining: Option<f64>,
    floor: f64,
) -> bool {
    !matches!(status, Some("quota_exhausted" | "disabled"))
        && (super::kiro_review::funded(remaining, floor)
            || (remaining.is_none() && status.is_none() && floor == 0.0))
}

impl ProviderKiroRoute {
    /// Retain the key's policy when no account can run inference. Strip
    /// account data, credentials and the routing identity before handoff.
    pub fn into_admission_policy(mut self) -> Box<Self> {
        self.account_name.clear();
        self.routing_identity.clear();
        self.auth_json.clear();
        self.api_region.clear();
        self.profile_arn = None;
        self.proxy = None;
        self.cached_balance = None;
        self.cached_cache = None;
        self.cached_status = Some("disabled".into());
        self.cached_remaining_credits = None;
        self.manual_usage_limit = None;
        Box::new(self)
    }

    /// Recheck the compact and detailed views. A known block in either wins.
    pub fn credit_allows_dispatch(&self) -> bool {
        let balance = self.cached_balance.as_ref().map(|b| b.remaining);
        let status = self.cached_cache.as_ref().map(|c| c.status.as_str());
        let floor = self.minimum_remaining_credits_before_block;
        kiro_credit_allows_dispatch(
            self.cached_status.as_deref(),
            self.cached_remaining_credits.or(balance),
            floor,
        ) && kiro_credit_allows_dispatch(status, balance.or(self.cached_remaining_credits), floor)
    }

    /// Reviews and the dedicated model pool never probe an unfunded account.
    pub fn has_review_credit(&self) -> bool {
        (self.cached_remaining_credits.is_some() || self.cached_balance.is_some())
            && self.credit_allows_dispatch()
    }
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


    use super::*;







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
}
