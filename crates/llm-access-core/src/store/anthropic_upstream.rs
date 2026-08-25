//! Admin/data-plane types for the Kiro-owned direct Anthropic upstream pool.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::ProviderProxyConfig;
use crate::provider::RouteStrategy;

/// Pool is disabled for the key.
pub const ANTHROPIC_UPSTREAM_POOL_MODE_DISABLED: &str = "disabled";
/// Try direct Anthropic pool first, then Kiro when direct upstream has no route
/// or returns a retryable upstream failure.
pub const ANTHROPIC_UPSTREAM_POOL_MODE_PREFERRED_BEFORE_KIRO: &str = "preferred_before_kiro";
/// Try Kiro first, then direct Anthropic only when Kiro does not support the
/// requested model id.
pub const ANTHROPIC_UPSTREAM_POOL_MODE_KIRO_BEFORE_ANTHROPIC: &str = "kiro_before_anthropic";
/// Only use the direct Anthropic pool for this key.
pub const ANTHROPIC_UPSTREAM_POOL_MODE_ONLY: &str = "only";

/// Default direct Anthropic API base URL.
pub const DEFAULT_ANTHROPIC_UPSTREAM_BASE_URL: &str = "https://api.anthropic.com";
/// Default manual scheduler weight for one direct Anthropic channel.
pub const DEFAULT_ANTHROPIC_UPSTREAM_WEIGHT: u64 = 100;
/// Default direct Anthropic channel concurrency.
pub const DEFAULT_ANTHROPIC_UPSTREAM_MAX_CONCURRENCY: u64 = 3;
/// Default rolling request starts per minute for one direct Anthropic channel.
pub const DEFAULT_ANTHROPIC_UPSTREAM_RPM_LIMIT: u64 = 5;
/// Default direct Anthropic channel pacing interval.
pub const DEFAULT_ANTHROPIC_UPSTREAM_MIN_START_INTERVAL_MS: u64 = 0;
/// Basis points representing a 100% cache hit rate.
pub const ANTHROPIC_CACHE_HIT_RATE_BASIS_POINTS: u32 = 10_000;
/// Maximum number of context-length cache hit rate rules per channel.
pub const MAX_ANTHROPIC_CACHE_HIT_RATE_LIMITS: usize = 32;

/// One context-length threshold for the billable cache-read hit-rate cap.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct AnthropicCacheHitRateLimit {
    /// Inclusive total input-token threshold where this cap starts applying.
    pub min_context_tokens: u64,
    /// Maximum billable cache-read ratio, in basis points.
    pub max_cache_hit_rate_basis_points: u32,
}

/// Validate a channel's context-length cache hit-rate limits.
pub fn validate_anthropic_cache_hit_rate_limits(
    limits: &[AnthropicCacheHitRateLimit],
) -> anyhow::Result<()> {
    if limits.len() > MAX_ANTHROPIC_CACHE_HIT_RATE_LIMITS {
        anyhow::bail!(
            "cache_hit_rate_limits must contain at most {MAX_ANTHROPIC_CACHE_HIT_RATE_LIMITS} \
             rules"
        );
    }
    let mut previous_threshold = None;
    let mut previous_rate = None;
    for (index, limit) in limits.iter().enumerate() {
        if limit.max_cache_hit_rate_basis_points > ANTHROPIC_CACHE_HIT_RATE_BASIS_POINTS {
            anyhow::bail!(
                "cache_hit_rate_limits[{index}].max_cache_hit_rate_basis_points must be between 0 \
                 and {ANTHROPIC_CACHE_HIT_RATE_BASIS_POINTS}"
            );
        }
        if previous_threshold.is_some_and(|value| limit.min_context_tokens <= value) {
            anyhow::bail!(
                "cache_hit_rate_limits[{index}].min_context_tokens must be strictly increasing"
            );
        }
        if previous_rate.is_some_and(|value| limit.max_cache_hit_rate_basis_points > value) {
            anyhow::bail!(
                "cache_hit_rate_limits[{index}].max_cache_hit_rate_basis_points must not increase \
                 as context grows"
            );
        }
        previous_threshold = Some(limit.min_context_tokens);
        previous_rate = Some(limit.max_cache_hit_rate_basis_points);
    }
    Ok(())
}

/// Cap billable cache-read tokens for one total input context.
///
/// An empty rule set, or a context below the first threshold, preserves the
/// upstream-reported cache-read count for backward compatibility.
pub fn cap_anthropic_cache_read_tokens(
    total_input_tokens: u64,
    cache_read_input_tokens: u64,
    limits: &[AnthropicCacheHitRateLimit],
) -> u64 {
    let Some(limit) = limits
        .iter()
        .rev()
        .find(|limit| total_input_tokens >= limit.min_context_tokens)
    else {
        return cache_read_input_tokens;
    };
    let capped_tokens = (u128::from(total_input_tokens)
        * u128::from(limit.max_cache_hit_rate_basis_points)
        / u128::from(ANTHROPIC_CACHE_HIT_RATE_BASIS_POINTS))
    .min(u128::from(u64::MAX)) as u64;
    cache_read_input_tokens.min(capped_tokens)
}

/// Return the normalized direct Anthropic pool mode, if supported.
pub fn normalize_anthropic_upstream_pool_mode(raw: &str) -> Option<&'static str> {
    match raw.trim() {
        ANTHROPIC_UPSTREAM_POOL_MODE_DISABLED => Some(ANTHROPIC_UPSTREAM_POOL_MODE_DISABLED),
        ANTHROPIC_UPSTREAM_POOL_MODE_PREFERRED_BEFORE_KIRO => {
            Some(ANTHROPIC_UPSTREAM_POOL_MODE_PREFERRED_BEFORE_KIRO)
        },
        ANTHROPIC_UPSTREAM_POOL_MODE_KIRO_BEFORE_ANTHROPIC => {
            Some(ANTHROPIC_UPSTREAM_POOL_MODE_KIRO_BEFORE_ANTHROPIC)
        },
        ANTHROPIC_UPSTREAM_POOL_MODE_ONLY => Some(ANTHROPIC_UPSTREAM_POOL_MODE_ONLY),
        _ => None,
    }
}

/// Default direct Anthropic pool mode for existing keys.
pub fn default_anthropic_upstream_pool_mode() -> String {
    ANTHROPIC_UPSTREAM_POOL_MODE_DISABLED.to_string()
}

/// Canonicalize a possibly missing direct Anthropic pool mode.
pub fn canonical_anthropic_upstream_pool_mode(raw: Option<&str>) -> String {
    raw.and_then(normalize_anthropic_upstream_pool_mode)
        .unwrap_or(ANTHROPIC_UPSTREAM_POOL_MODE_DISABLED)
        .to_string()
}

/// Admin-facing token rollup for one direct Anthropic upstream channel.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct AdminAnthropicUpstreamUsageRollup {
    /// Accumulated uncached input tokens.
    pub input_uncached_tokens: u64,
    /// Accumulated cached input tokens.
    pub input_cached_tokens: u64,
    /// Accumulated output tokens.
    pub output_tokens: u64,
    /// Accumulated billable tokens.
    pub billable_tokens: u64,
    /// Successful/error events where upstream usage was absent.
    pub usage_missing_events: u64,
    /// Last recorded usage timestamp.
    pub last_used_at: Option<i64>,
}

/// Admin-facing direct Anthropic channel card.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AdminAnthropicUpstreamChannel {
    /// Stable channel name.
    pub name: String,
    /// Human-facing status.
    pub status: String,
    /// Anthropic-compatible base URL, usually `https://api.anthropic.com/v1`.
    pub base_url: String,
    /// Whether an API key is configured without exposing the secret.
    pub has_api_key: bool,
    /// Manual scheduler weight.
    pub weight: u64,
    /// Channel-level concurrency cap.
    pub max_concurrency: u64,
    /// Rolling request starts allowed per minute for this channel.
    #[serde(default = "default_anthropic_upstream_rpm_limit")]
    pub rpm_limit: u64,
    /// Channel-level pacing interval.
    pub min_start_interval_ms: u64,
    /// Context-length thresholds that cap the billable cache-read hit rate.
    #[serde(default)]
    pub cache_hit_rate_limits: Vec<AnthropicCacheHitRateLimit>,
    /// `inherit`, `direct`, or `fixed`.
    pub proxy_mode: String,
    /// Fixed proxy config id when `proxy_mode = fixed`.
    pub proxy_config_id: Option<String>,
    /// Last hot-path error, if any.
    pub last_error: Option<String>,
    /// Latest upstream-visible model ids from an admin `/models` refresh.
    #[serde(default)]
    pub models: Vec<String>,
    /// Latest `/models` refresh status.
    #[serde(default)]
    pub last_models_status: Option<String>,
    /// Latest `/models` refresh latency.
    #[serde(default)]
    pub last_models_latency_ms: Option<u64>,
    /// Latest `/models` refresh timestamp.
    #[serde(default)]
    pub last_models_checked_at: Option<i64>,
    /// Latest `/models` refresh error summary.
    #[serde(default)]
    pub last_models_error: Option<String>,
    /// Latest admin `/messages` test model.
    #[serde(default)]
    pub last_test_model: Option<String>,
    /// Latest admin `/messages` test status.
    #[serde(default)]
    pub last_test_status: Option<String>,
    /// Latest admin `/messages` test latency.
    #[serde(default)]
    pub last_test_latency_ms: Option<u64>,
    /// Latest admin `/messages` test timestamp.
    #[serde(default)]
    pub last_test_at: Option<i64>,
    /// Latest admin `/messages` test error summary.
    #[serde(default)]
    pub last_test_error: Option<String>,
    /// Token rollup for this channel.
    pub usage: AdminAnthropicUpstreamUsageRollup,
    /// Creation timestamp.
    pub created_at: i64,
    /// Update timestamp.
    pub updated_at: i64,
}

/// One page of direct Anthropic channels.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AdminAnthropicUpstreamChannelsPage {
    /// Page rows.
    pub channels: Vec<AdminAnthropicUpstreamChannel>,
    /// Total rows before pagination.
    pub total: usize,
    /// Page limit.
    pub limit: usize,
    /// Page offset.
    pub offset: usize,
    /// Whether another page is available.
    pub has_more: bool,
}

/// Internal admin probe target, including secret material and resolved proxy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdminAnthropicUpstreamProbeTarget {
    /// Stable channel name.
    pub name: String,
    /// Anthropic-compatible base URL.
    pub base_url: String,
    /// API key sent as `x-api-key`.
    pub api_key: String,
    /// Rolling request starts allowed per minute for this channel.
    pub rpm_limit: u64,
    /// Resolved proxy settings for this probe request.
    pub proxy: Option<ProviderProxyConfig>,
    /// Proxy resolution error, when channel config exists but cannot produce a
    /// usable proxy.
    pub proxy_error: Option<String>,
    /// Last model-test probe timestamp, used for admin-side cooldown.
    pub last_test_at: Option<i64>,
}

/// Latest `/models` refresh state to persist for one upstream channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdminAnthropicUpstreamModelsStatusUpdate {
    /// Model ids returned by the upstream key.
    pub model_ids: Vec<String>,
    /// Stable status label: `ok`, `http_<code>`, or `error`.
    pub status: String,
    /// Observed request latency.
    pub latency_ms: Option<u64>,
    /// Probe timestamp.
    pub checked_at_ms: i64,
    /// Sanitized error summary.
    pub error: Option<String>,
}

/// Latest `/messages` model-test state to persist for one upstream channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdminAnthropicUpstreamTestStatusUpdate {
    /// Tested model id.
    pub model: String,
    /// Stable status label: `ok`, `http_<code>`, or `error`.
    pub status: String,
    /// Observed request latency.
    pub latency_ms: Option<u64>,
    /// Probe timestamp.
    pub checked_at_ms: i64,
    /// Sanitized error summary.
    pub error: Option<String>,
}

/// New direct Anthropic channel after admin request normalization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewAdminAnthropicUpstreamChannel {
    /// Stable channel name.
    pub name: String,
    /// Channel status.
    pub status: String,
    /// Anthropic-compatible base URL.
    pub base_url: String,
    /// API key for `x-api-key`.
    pub api_key: String,
    /// Manual scheduler weight.
    pub weight: u64,
    /// Channel-level concurrency cap.
    pub max_concurrency: u64,
    /// Rolling request starts allowed per minute for this channel.
    pub rpm_limit: u64,
    /// Channel-level pacing interval.
    pub min_start_interval_ms: u64,
    /// Context-length thresholds that cap the billable cache-read hit rate.
    pub cache_hit_rate_limits: Vec<AnthropicCacheHitRateLimit>,
    /// `inherit`, `direct`, or `fixed`.
    pub proxy_mode: String,
    /// Fixed proxy config id when `proxy_mode = fixed`.
    pub proxy_config_id: Option<String>,
    /// Creation timestamp.
    pub created_at_ms: i64,
}

/// Direct Anthropic channel patch after admin request normalization.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AdminAnthropicUpstreamChannelPatch {
    /// New channel status.
    pub status: Option<String>,
    /// New base URL.
    pub base_url: Option<String>,
    /// Replace API key. `None` means leave as-is.
    pub api_key: Option<String>,
    /// New manual scheduler weight.
    pub weight: Option<u64>,
    /// New channel-level concurrency cap.
    pub max_concurrency: Option<u64>,
    /// New rolling request starts per minute for this channel.
    pub rpm_limit: Option<u64>,
    /// New channel-level pacing interval.
    pub min_start_interval_ms: Option<u64>,
    /// Replace context-length cache hit-rate limits.
    pub cache_hit_rate_limits: Option<Vec<AnthropicCacheHitRateLimit>>,
    /// New proxy mode.
    pub proxy_mode: Option<String>,
    /// New fixed proxy config id.
    pub proxy_config_id: Option<Option<String>>,
    /// Explicitly clear last_error.
    pub clear_last_error: bool,
    /// Update timestamp.
    pub updated_at_ms: i64,
}

/// Hot-path usage increment for one direct Anthropic channel.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AnthropicUpstreamChannelUsageDelta {
    /// Uncached input tokens.
    pub input_uncached_tokens: u64,
    /// Cached input tokens.
    pub input_cached_tokens: u64,
    /// Output tokens.
    pub output_tokens: u64,
    /// Billable tokens.
    pub billable_tokens: u64,
    /// Whether upstream usage was missing.
    pub usage_missing: bool,
    /// Usage timestamp.
    pub used_at_ms: i64,
}

/// Resolved direct Anthropic channel selected for one provider request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderAnthropicUpstreamRoute {
    /// Selected channel name.
    pub channel_name: String,
    /// Pool mode captured from the key route config.
    pub pool_mode_at_event: String,
    /// Account group id from the key route config at resolution time.
    pub account_group_id_at_event: Option<String>,
    /// Effective route strategy from the Kiro key route config at resolution
    /// time.
    pub route_strategy_at_event: RouteStrategy,
    /// Anthropic-compatible base URL.
    pub base_url: String,
    /// API key sent as `x-api-key`.
    pub api_key: String,
    /// Manual scheduler weight.
    pub weight: u64,
    /// Key-level concurrency cap.
    pub request_max_concurrency: Option<u64>,
    /// Key-level pacing interval.
    pub request_min_start_interval_ms: Option<u64>,
    /// Whether keyword moderation blocks requests for this Kiro key route.
    pub moderation_enabled: bool,
    /// Channel-level concurrency cap.
    pub channel_max_concurrency: u64,
    /// Rolling request starts allowed per minute for this channel.
    pub channel_rpm_limit: u64,
    /// Channel-level pacing interval.
    pub channel_min_start_interval_ms: u64,
    /// Context-length thresholds that cap the billable cache-read hit rate.
    pub cache_hit_rate_limits: Vec<AnthropicCacheHitRateLimit>,
    /// JSON object mapping public model names to upstream Anthropic model
    /// names.
    pub model_name_map_json: String,
    /// Effective Kiro billable multiplier JSON reused for key quota math.
    pub billable_model_multipliers_json: String,
    /// Resolved proxy settings for this upstream request.
    pub proxy: Option<ProviderProxyConfig>,
}

const fn default_anthropic_upstream_rpm_limit() -> u64 {
    DEFAULT_ANTHROPIC_UPSTREAM_RPM_LIMIT
}

/// Per-request direct Anthropic routing plan for a Kiro key.
#[derive(Debug, Clone, PartialEq)]
pub struct ProviderAnthropicUpstreamResolution {
    /// Canonical key-level pool mode.
    pub pool_mode: String,
    /// Exact request-model to preferred direct Anthropic channel map.
    pub model_channel_preferences: BTreeMap<String, String>,
    /// Eligible direct upstream candidates for this request.
    pub routes: Vec<ProviderAnthropicUpstreamRoute>,
    /// Snapshot-load timing from the shared Kiro request snapshot used to
    /// decide pool mode. Kiro dispatch folds this into usage when falling
    /// back so a disabled-pool pre-check cannot hide a cold cache rebuild.
    pub kiro_snapshot_timing: super::routes::KiroRouteResolveTiming,
}

impl ProviderAnthropicUpstreamResolution {
    /// Build the default disabled routing plan.
    pub fn disabled() -> Self {
        Self {
            pool_mode: default_anthropic_upstream_pool_mode(),
            model_channel_preferences: BTreeMap::new(),
            routes: Vec::new(),
            kiro_snapshot_timing: super::routes::KiroRouteResolveTiming::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        cap_anthropic_cache_read_tokens, validate_anthropic_cache_hit_rate_limits,
        AnthropicCacheHitRateLimit,
    };

    #[test]
    fn cache_hit_rate_limit_selects_context_threshold_and_caps_cache_reads() {
        let limits = [
            AnthropicCacheHitRateLimit {
                min_context_tokens: 0,
                max_cache_hit_rate_basis_points: 9_000,
            },
            AnthropicCacheHitRateLimit {
                min_context_tokens: 32_000,
                max_cache_hit_rate_basis_points: 7_000,
            },
            AnthropicCacheHitRateLimit {
                min_context_tokens: 128_000,
                max_cache_hit_rate_basis_points: 4_000,
            },
        ];

        assert_eq!(cap_anthropic_cache_read_tokens(31_999, 30_000, &limits), 28_799);
        assert_eq!(cap_anthropic_cache_read_tokens(32_000, 30_000, &limits), 22_400);
        assert_eq!(cap_anthropic_cache_read_tokens(200_000, 150_000, &limits), 80_000);
        assert_eq!(cap_anthropic_cache_read_tokens(200_000, 50_000, &limits), 50_000);
    }

    #[test]
    fn cache_hit_rate_limit_preserves_usage_without_an_applicable_rule() {
        let limits = [AnthropicCacheHitRateLimit {
            min_context_tokens: 32_000,
            max_cache_hit_rate_basis_points: 5_000,
        }];

        assert_eq!(cap_anthropic_cache_read_tokens(10_000, 9_000, &[]), 9_000);
        assert_eq!(cap_anthropic_cache_read_tokens(10_000, 9_000, &limits), 9_000);
    }

    #[test]
    fn cache_hit_rate_limit_validation_requires_ordered_non_increasing_rules() {
        assert!(validate_anthropic_cache_hit_rate_limits(&[
            AnthropicCacheHitRateLimit {
                min_context_tokens: 0,
                max_cache_hit_rate_basis_points: 8_000,
            },
            AnthropicCacheHitRateLimit {
                min_context_tokens: 32_000,
                max_cache_hit_rate_basis_points: 6_000,
            },
        ])
        .is_ok());
        assert!(validate_anthropic_cache_hit_rate_limits(&[
            AnthropicCacheHitRateLimit {
                min_context_tokens: 32_000,
                max_cache_hit_rate_basis_points: 6_000,
            },
            AnthropicCacheHitRateLimit {
                min_context_tokens: 32_000,
                max_cache_hit_rate_basis_points: 5_000,
            },
        ])
        .is_err());
        assert!(validate_anthropic_cache_hit_rate_limits(&[
            AnthropicCacheHitRateLimit {
                min_context_tokens: 0,
                max_cache_hit_rate_basis_points: 6_000,
            },
            AnthropicCacheHitRateLimit {
                min_context_tokens: 32_000,
                max_cache_hit_rate_basis_points: 7_000,
            },
        ])
        .is_err());
        assert!(validate_anthropic_cache_hit_rate_limits(&[AnthropicCacheHitRateLimit {
            min_context_tokens: 0,
            max_cache_hit_rate_basis_points: 10_001,
        },])
        .is_err());
    }
}
