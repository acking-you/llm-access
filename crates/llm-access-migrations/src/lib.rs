//! Versioned SQL migrations for the standalone LLM access service.

#[cfg(feature="postgres")]
use anyhow::{Context, Result};
#[cfg(feature="postgres")]
use sqlx_core::{query, query_scalar, raw_sql};

/// One embedded SQL migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SqlMigration {
    /// Monotonic schema version.
    pub version: i64,
    /// Human-readable migration name.
    pub name: &'static str,
    /// SQL body.
    pub sql: &'static str,
}

const DUCKDB_MIGRATIONS: &[SqlMigration] = &[
    SqlMigration {
        version: 1,
        name: "init",
        sql: include_str!("../migrations/duckdb/0001_init.sql"),
    },
    SqlMigration {
        version: 2,
        name: "drop_explicit_art_indexes",
        sql: include_str!("../migrations/duckdb/0002_drop_explicit_art_indexes.sql"),
    },
    SqlMigration {
        version: 3,
        name: "proxy_traffic_rollups",
        sql: include_str!("../migrations/duckdb/0003_proxy_traffic_rollups.sql"),
    },
    SqlMigration {
        version: 4,
        name: "usage_error_classification",
        sql: include_str!("../migrations/duckdb/0004_usage_error_classification.sql"),
    },
    SqlMigration {
        version: 5,
        name: "usage_image_metrics",
        sql: include_str!("../migrations/duckdb/0005_usage_image_metrics.sql"),
    },
    SqlMigration {
        version: 6,
        name: "usage_retry_details",
        sql: include_str!("../migrations/duckdb/0006_usage_retry_details.sql"),
    },
    SqlMigration {
        version: 7,
        name: "usage_upstream_request",
        sql: include_str!("../migrations/duckdb/0007_usage_upstream_request.sql"),
    },
    SqlMigration {
        version: 8,
        name: "usage_route_resolve",
        sql: include_str!("../migrations/duckdb/0008_usage_route_resolve.sql"),
    },
    SqlMigration {
        version: 9,
        name: "usage_receipts",
        sql: include_str!("../migrations/duckdb/0009_usage_receipts.sql"),
    },
    SqlMigration {
        version: 10,
        name: "usage_harness",
        sql: include_str!("../migrations/duckdb/0010_usage_harness.sql"),
    },
];

const POSTGRES_MIGRATIONS: &[SqlMigration] = &[
    SqlMigration {
        version: 1,
        name: "init",
        sql: include_str!("../migrations/postgres/0001_init.sql"),
    },
    SqlMigration {
        version: 2,
        name: "followups",
        sql: include_str!("../migrations/postgres/0002_followups.sql"),
    },
    SqlMigration {
        version: 11,
        name: "proxy_config_node_overrides",
        sql: include_str!("../migrations/postgres/0011_proxy_config_node_overrides.sql"),
    },
    SqlMigration {
        version: 12,
        name: "proxy_config_endpoint_checks",
        sql: include_str!("../migrations/postgres/0012_proxy_config_endpoint_checks.sql"),
    },
    SqlMigration {
        version: 13,
        name: "kiro_remote_media_resolution",
        sql: include_str!("../migrations/postgres/0013_kiro_remote_media_resolution.sql"),
    },
    SqlMigration {
        version: 14,
        name: "codex_fast_toggle",
        sql: include_str!("../migrations/postgres/0014_codex_fast_toggle.sql"),
    },
    SqlMigration {
        version: 15,
        name: "usage_catalog",
        sql: include_str!("../migrations/postgres/0015_usage_catalog.sql"),
    },
    SqlMigration {
        version: 16,
        name: "usage_catalog_segment_filters",
        sql: include_str!("../migrations/postgres/0016_usage_catalog_segment_filters.sql"),
    },
    SqlMigration {
        version: 17,
        name: "kiro_latency_routing_toggle",
        sql: include_str!("../migrations/postgres/0017_kiro_latency_routing_toggle.sql"),
    },
    SqlMigration {
        version: 18,
        name: "kiro_context_usage_threshold",
        sql: include_str!("../migrations/postgres/0018_kiro_context_usage_threshold.sql"),
    },
    SqlMigration {
        version: 19,
        name: "kiro_compact_trigger",
        sql: include_str!("../migrations/postgres/0019_kiro_compact_trigger.sql"),
    },
    SqlMigration {
        version: 20,
        name: "kiro_protected_content_validation",
        sql: include_str!("../migrations/postgres/0020_kiro_protected_content_validation.sql"),
    },
    SqlMigration {
        version: 21,
        name: "kiro_cctest_text_handling",
        sql: include_str!("../migrations/postgres/0021_kiro_cctest_text_handling.sql"),
    },
    SqlMigration {
        version: 22,
        name: "kiro_cctest_proxy_config",
        sql: include_str!("../migrations/postgres/0022_kiro_cctest_proxy_config.sql"),
    },
    SqlMigration {
        version: 23,
        name: "codex_session_affinity_config",
        sql: include_str!("../migrations/postgres/0023_codex_session_affinity_config.sql"),
    },
    SqlMigration {
        version: 24,
        name: "kiro_cache_snapshot_config",
        sql: include_str!("../migrations/postgres/0024_kiro_cache_snapshot_config.sql"),
    },
    SqlMigration {
        version: 25,
        name: "usage_rollup_applied_batches",
        sql: include_str!("../migrations/postgres/0025_usage_rollup_applied_batches.sql"),
    },
    SqlMigration {
        version: 26,
        name: "kiro_pool_strategy",
        sql: include_str!("../migrations/postgres/0026_kiro_pool_strategy.sql"),
    },
    SqlMigration {
        version: 27,
        name: "proxy_config_traffic_snapshots",
        sql: include_str!("../migrations/postgres/0027_proxy_config_traffic_snapshots.sql"),
    },
    SqlMigration {
        version: 28,
        name: "codex_client_version_0142",
        sql: include_str!("../migrations/postgres/0028_codex_client_version_0142.sql"),
    },
    SqlMigration {
        version: 29,
        name: "codex_strict_session_rejection",
        sql: include_str!("../migrations/postgres/0029_codex_strict_session_rejection.sql"),
    },
    SqlMigration {
        version: 30,
        name: "codex_image_generation_toggle",
        sql: include_str!("../migrations/postgres/0030_codex_image_generation_toggle.sql"),
    },
    SqlMigration {
        version: 31,
        name: "codex_image_key_usage_rollup",
        sql: include_str!("../migrations/postgres/0031_codex_image_key_usage_rollup.sql"),
    },
    SqlMigration {
        version: 32,
        name: "codex_image_direct_toggle",
        sql: include_str!("../migrations/postgres/0032_codex_image_direct_toggle.sql"),
    },
    SqlMigration {
        version: 33,
        name: "anthropic_upstream_pool",
        sql: include_str!("../migrations/postgres/0033_anthropic_upstream_pool.sql"),
    },
    SqlMigration {
        version: 34,
        name: "anthropic_upstream_probe_state",
        sql: include_str!("../migrations/postgres/0034_anthropic_upstream_probe_state.sql"),
    },
    SqlMigration {
        version: 35,
        name: "kiro_model_group_preferences",
        sql: include_str!("../migrations/postgres/0035_kiro_model_group_preferences.sql"),
    },
    SqlMigration {
        version: 36,
        name: "keyword_moderation",
        sql: include_str!("../migrations/postgres/0036_keyword_moderation.sql"),
    },
    SqlMigration {
        version: 37,
        name: "moderation_categories",
        sql: include_str!("../migrations/postgres/0037_moderation_categories.sql"),
    },
    SqlMigration {
        version: 38,
        name: "per_key_moderation_toggle",
        sql: include_str!("../migrations/postgres/0038_per_key_moderation_toggle.sql"),
    },
    SqlMigration {
        version: 39,
        name: "moderation_ai_review",
        sql: include_str!("../migrations/postgres/0039_moderation_ai_review.sql"),
    },
    SqlMigration {
        version: 40,
        name: "moderation_ai_review_loop",
        sql: include_str!("../migrations/postgres/0040_moderation_ai_review_loop.sql"),
    },
    SqlMigration {
        version: 41,
        name: "moderation_ai_review_prompts",
        sql: include_str!("../migrations/postgres/0041_moderation_ai_review_prompts.sql"),
    },
    SqlMigration {
        version: 42,
        name: "moderation_content_group",
        sql: include_str!("../migrations/postgres/0042_moderation_content_group.sql"),
    },
    SqlMigration {
        version: 43,
        name: "drop_ai_review_skipped_sessions",
        sql: include_str!("../migrations/postgres/0043_drop_ai_review_skipped_sessions.sql"),
    },
    SqlMigration {
        version: 44,
        name: "kiro_before_anthropic_pool_mode",
        sql: include_str!("../migrations/postgres/0044_kiro_before_anthropic_pool_mode.sql"),
    },
    SqlMigration {
        version: 45,
        name: "kiro_model_channel_preferences",
        sql: include_str!("../migrations/postgres/0045_kiro_model_channel_preferences.sql"),
    },
    SqlMigration {
        version: 46,
        name: "codex_reset_credit_attempts",
        sql: include_str!("../migrations/postgres/0046_codex_reset_credit_attempts.sql"),
    },
    SqlMigration {
        version: 47,
        name: "codex_client_version_0144",
        sql: include_str!("../migrations/postgres/0047_codex_client_version_0144.sql"),
    },
    SqlMigration {
        version: 48,
        name: "codex_responses_lite_toggle",
        sql: include_str!("../migrations/postgres/0048_codex_responses_lite_toggle.sql"),
    },
    SqlMigration {
        version: 49,
        name: "ai_review_manual_api_key",
        sql: include_str!("../migrations/postgres/0049_ai_review_manual_api_key.sql"),
    },
    SqlMigration {
        version: 50,
        name: "codex_upstream_error_cooldown",
        sql: include_str!("../migrations/postgres/0050_codex_upstream_error_cooldown.sql"),
    },
    SqlMigration {
        version: 51,
        name: "account_rpm_limits",
        sql: include_str!("../migrations/postgres/0051_account_rpm_limits.sql"),
    },
    SqlMigration {
        version: 52,
        name: "anthropic_cache_hit_rate_limits",
        sql: include_str!("../migrations/postgres/0052_anthropic_cache_hit_rate_limits.sql"),
    },
    SqlMigration {
        version: 53,
        name: "moderation_allowlist",
        sql: include_str!("../migrations/postgres/0053_moderation_allowlist.sql"),
    },
    SqlMigration {
        version: 54,
        name: "codex_full_request_logging_toggle",
        sql: include_str!("../migrations/postgres/0054_codex_full_request_logging_toggle.sql"),
    },
    SqlMigration {
        version: 55,
        name: "kiro_model_profiles",
        sql: include_str!("../migrations/postgres/0055_kiro_model_profiles.sql"),
    },
    SqlMigration {
        version: 56,
        name: "kiro_policy_model_fallback",
        sql: include_str!("../migrations/postgres/0056_kiro_policy_model_fallback.sql"),
    },
    SqlMigration {
        version: 57,
        name: "codex_client_version_0148",
        sql: include_str!("../migrations/postgres/0057_codex_client_version_0148.sql"),
    },
    SqlMigration {
        version: 58,
        name: "kiro_thinking_guard",
        sql: include_str!("../migrations/postgres/0058_kiro_thinking_guard.sql"),
    },
    SqlMigration {
        version: 59,
        name: "codex_account_installation_id",
        sql: include_str!("../migrations/postgres/0059_codex_account_installation_id.sql"),
    },
    SqlMigration {
        version: 60,
        name: "kiro_upstream_headers_timeout",
        sql: include_str!("../migrations/postgres/0060_kiro_upstream_headers_timeout.sql"),
    },
    SqlMigration {
        version: 61,
        name: "account_model_usage_pricing",
        sql: include_str!("../migrations/postgres/0061_account_model_usage_pricing.sql"),
    },
    SqlMigration {
        version: 62,
        name: "kiro_model_system_prompt_token_offset",
        sql: include_str!("../migrations/postgres/0062_kiro_model_system_prompt_token_offset.sql"),
    },
    SqlMigration {
        version: 63,
        name: "codex_client_version_0149",
        sql: include_str!("../migrations/postgres/0063_codex_client_version_0149.sql"),
    },
    SqlMigration {
        version: 64,
        name: "kiro_stream_timeouts",
        sql: include_str!("../migrations/postgres/0064_kiro_stream_timeouts.sql"),
    },
    SqlMigration {
        version: 65,
        name: "kiro_stream_idle_timeout_90s",
        sql: include_str!("../migrations/postgres/0065_kiro_stream_idle_timeout_90s.sql"),
    },
    SqlMigration {
        version: 66,
        name: "kiro_auth_refresh_concurrency",
        sql: include_str!("../migrations/postgres/0066_kiro_auth_refresh_concurrency.sql"),
    },
    SqlMigration {
        version: 67,
        name: "dispatch_cache_budget",
        sql: include_str!("../migrations/postgres/0067_dispatch_cache_budget.sql"),
    },
    SqlMigration {
        version: 68,
        name: "codex_usage_pre_subtraction",
        sql: include_str!("../migrations/postgres/0068_codex_usage_pre_subtraction.sql"),
    },
    SqlMigration {
        version: 69,
        name: "codex_client_version_0150_1",
        sql: include_str!("../migrations/postgres/0069_codex_client_version_0150_1.sql"),
    },
    // Versions 70 and 71 were deployed from the long-lived Cursor feature
    // branch into the shared production migration ledger. Migration identity
    // is a database-wide contract, so keep both entries even as the runtime is
    // simplified away from the original ACP design.
    SqlMigration {
        version: 70,
        name: "cursor_acp",
        sql: include_str!("../migrations/postgres/0070_cursor_acp.sql"),
    },
    SqlMigration {
        version: 71,
        name: "cursor_accounts",
        sql: include_str!("../migrations/postgres/0071_cursor_accounts.sql"),
    },
    SqlMigration {
        version: 72,
        name: "codex_upstream_error_cooldown_60_seconds",
        sql: include_str!(
            "../migrations/postgres/0072_codex_upstream_error_cooldown_60_seconds.sql"
        ),
    },
    SqlMigration {
        version: 73,
        name: "codex_client_version_0152",
        sql: include_str!("../migrations/postgres/0073_codex_client_version_0152.sql"),
    },
    SqlMigration {
        version: 74,
        name: "cursor_shared_control_plane",
        sql: include_str!("../migrations/postgres/0074_cursor_shared_control_plane.sql"),
    },
    SqlMigration {
        version: 75,
        name: "cursor_upstream_snapshot",
        sql: include_str!("../migrations/postgres/0075_cursor_upstream_snapshot.sql"),
    },
    SqlMigration {
        version: 76,
        name: "cursor_usage_pricing",
        sql: include_str!("../migrations/postgres/0076_cursor_usage_pricing.sql"),
    },
    SqlMigration {
        version: 77,
        name: "moderation_fallback",
        sql: include_str!("../migrations/postgres/0077_moderation_fallback.sql"),
    },
    SqlMigration {
        version: 78,
        name: "codex_astra_cache_write_pricing",
        sql: include_str!("../migrations/postgres/0078_codex_astra_cache_write_pricing.sql"),
    },
    SqlMigration {
        version: 79,
        name: "moderation_review_confirmation",
        sql: include_str!("../migrations/postgres/0079_moderation_review_confirmation.sql"),
    },
    SqlMigration {
        version: 80,
        name: "oauth_sessions",
        sql: include_str!("../migrations/postgres/0080_oauth_sessions.sql"),
    },
    SqlMigration {
        version: 81,
        name: "codex_client_version_0153_4",
        sql: include_str!("../migrations/postgres/0081_codex_client_version_0153_4.sql"),
    },
    SqlMigration {
        version: 82,
        name: "codex_session_capacity",
        sql: include_str!("../migrations/postgres/0082_codex_session_capacity.sql"),
    },
    SqlMigration {
        version: 83,
        name: "codex_session_capacity_enabled_defaults",
        sql: include_str!(
            "../migrations/postgres/0083_codex_session_capacity_enabled_defaults.sql"
        ),
    },
    SqlMigration {
        version: 84,
        name: "codex_key_rpm_exemption",
        sql: include_str!("../migrations/postgres/0084_codex_key_rpm_exemption.sql"),
    },
    SqlMigration {
        version: 85,
        name: "grok_bot_oauth",
        sql: include_str!("../migrations/postgres/0085_grok_bot_oauth.sql"),
    },
    SqlMigration {
        version: 86,
        name: "grok_reset_credits",
        sql: include_str!("../migrations/postgres/0086_grok_reset_credits.sql"),
    },
    SqlMigration {
        version: 87,
        name: "global_request_rpm_limit",
        sql: include_str!("../migrations/postgres/0087_global_request_rpm_limit.sql"),
    },
    SqlMigration {
        version: 88,
        name: "codex_client_version_0154",
        sql: include_str!("../migrations/postgres/0088_codex_client_version_0154.sql"),
    },
    SqlMigration {
        version: 89,
        name: "kiro_ide_10437_watchdog",
        sql: include_str!("../migrations/postgres/0089_kiro_ide_10437_watchdog.sql"),
    },
    SqlMigration {
        version: 90,
        name: "antigravity_oauth",
        sql: include_str!("../migrations/postgres/0090_antigravity_oauth.sql"),
    },
    SqlMigration {
        version: 91,
        name: "managed_accounts",
        sql: include_str!("../migrations/postgres/0091_managed_accounts.sql"),
    },
    SqlMigration {
        version: 92,
        name: "antigravity_control_plane",
        sql: include_str!("../migrations/postgres/0092_antigravity_control_plane.sql"),
    },
    SqlMigration {
        version: 93,
        name: "antigravity_model_prices",
        sql: include_str!("../migrations/postgres/0093_antigravity_model_prices.sql"),
    },
    SqlMigration {
        version: 94,
        name: "moderation_fallback_chain",
        sql: include_str!("../migrations/postgres/0094_moderation_fallback_chain.sql"),
    },
    SqlMigration {
        version: 95,
        name: "codex_fast_default_off",
        sql: include_str!("../migrations/postgres/0095_codex_fast_default_off.sql"),
    },
    SqlMigration {
        version: 96,
        name: "codex_session_packing_targets",
        sql: include_str!("../migrations/postgres/0096_codex_session_packing_targets.sql"),
    },
    SqlMigration {
        version: 97,
        name: "codex_session_lifecycle",
        sql: include_str!("../migrations/postgres/0097_codex_session_lifecycle.sql"),
    },
    SqlMigration {
        version: 98,
        name: "codex_key_fallback",
        sql: include_str!("../migrations/postgres/0098_codex_key_fallback.sql"),
    },
    SqlMigration {
        version: 99,
        name: "cursor_key_cache_rate",
        sql: include_str!("../migrations/postgres/0099_cursor_key_cache_rate.sql"),
    },
    SqlMigration {
        version: 100,
        name: "key_reasoning_effort",
        sql: include_str!("../migrations/postgres/0100_key_reasoning_effort.sql"),
    },
    SqlMigration {
        version: 101,
        name: "codex_fast_mode",
        sql: include_str!("../migrations/postgres/0101_codex_fast_mode.sql"),
    },
    SqlMigration {
        version: 102,
        name: "managed_cache_default",
        sql: include_str!("../migrations/postgres/0102_managed_cache_default.sql"),
    },
    SqlMigration {
        version: 103,
        name: "codex_client_version_0155_1",
        sql: include_str!("../migrations/postgres/0103_codex_client_version_0155_1.sql"),
    },
    SqlMigration {
        version: 104,
        name: "codex_turn_state",
        sql: include_str!("../migrations/postgres/0104_codex_turn_state.sql"),
    },
    SqlMigration {
        version: 105,
        name: "codex_turn_state_proxy_binding",
        sql: include_str!("../migrations/postgres/0105_codex_turn_state_proxy_binding.sql"),
    },
    SqlMigration {
        version: 106,
        name: "codex_turn_state_model_fallback",
        sql: include_str!("../migrations/postgres/0106_codex_turn_state_model_fallback.sql"),
    },
    SqlMigration {
        version: 107,
        name: "codex_turn_state_idle_lease",
        sql: include_str!("../migrations/postgres/0107_codex_turn_state_idle_lease.sql"),
    },
    SqlMigration {
        version: 108,
        name: "fallback_service_catalog",
        sql: include_str!("../migrations/postgres/0108_fallback_service_catalog.sql"),
    },
    SqlMigration {
        version: 109,
        name: "codex_strip_encrypted_content",
        sql: include_str!("../migrations/postgres/0109_codex_strip_encrypted_content.sql"),
    },
    SqlMigration {
        version: 110,
        name: "codex_gpt6_sol_luna_pricing",
        sql: include_str!("../migrations/postgres/0110_codex_gpt6_sol_luna_pricing.sql"),
    },
    SqlMigration {
        version: 111,
        name: "upstream_model_catalogs",
        sql: include_str!("../migrations/postgres/0111_upstream_model_catalogs.sql"),
    },
    SqlMigration {
        version: 112,
        name: "codex_turn_state_opt_in",
        sql: include_str!("../migrations/postgres/0112_codex_turn_state_opt_in.sql"),
    },
    SqlMigration {
        version: 113,
        name: "key_reasoning_mode",
        sql: include_str!("../migrations/postgres/0113_key_reasoning_mode.sql"),
    },
    SqlMigration {
        version: 114,
        name: "kiro_context_compaction",
        sql: include_str!("../migrations/postgres/0114_kiro_context_compaction.sql"),
    },
    SqlMigration {
        version: 115,
        name: "codex_protocol_0159",
        sql: include_str!("../migrations/postgres/0115_codex_protocol_0159.sql"),
    },
    SqlMigration {
        version: 116,
        name: "remove_codex_turn_state",
        sql: include_str!("../migrations/postgres/0116_remove_codex_turn_state.sql"),
    },
    SqlMigration {
        version: 117,
        name: "codex_identity_cache",
        sql: include_str!("../migrations/postgres/0117_codex_identity_cache.sql"),
    },
    SqlMigration {
        version: 118,
        name: "key_reasoning_cap",
        sql: include_str!("../migrations/postgres/0118_key_reasoning_cap.sql"),
    },
    SqlMigration {
        version: 119,
        name: "kiro_low_load_routing",
        sql: include_str!("../migrations/postgres/0119_kiro_low_load_routing.sql"),
    },
    SqlMigration {
        version: 120,
        name: "codex_protocol_0162",
        sql: include_str!("../migrations/postgres/0120_codex_protocol_0162.sql"),
    },
    SqlMigration {
        version: 121,
        name: "codex_identity_ledger",
        sql: include_str!("../migrations/postgres/0121_codex_identity_ledger.sql"),
    },
    SqlMigration {
        version: 122,
        name: "kiro_rate_limit_cooldown",
        sql: include_str!("../migrations/postgres/0122_kiro_rate_limit_cooldown.sql"),
    },
    SqlMigration {
        version: 123,
        name: "kiro_claude_auto_approve",
        sql: include_str!("../migrations/postgres/0123_kiro_claude_auto_approve.sql"),
    },
    SqlMigration {
        version: 124,
        name: "account_credit_usage",
        sql: include_str!("../migrations/postgres/0124_account_credit_usage.sql"),
    },
    SqlMigration {
        version: 125,
        name: "kiro_review_key",
        sql: include_str!("../migrations/postgres/0125_kiro_review_key.sql"),
    },
    SqlMigration {
        version: 126,
        name: "opencode_control_plane",
        sql: include_str!("../migrations/postgres/0126_opencode_control_plane.sql"),
    },
    SqlMigration {
        version: 127,
        name: "kiro_image_pruning",
        sql: include_str!("../migrations/postgres/0127_kiro_image_pruning.sql"),
    },
    SqlMigration {
        version: 128,
        name: "kiro_review_profile",
        sql: include_str!("../migrations/postgres/0128_kiro_review_profile.sql"),
    },
    SqlMigration {
        version: 129,
        name: "kiro_review_policy",
        sql: include_str!("../migrations/postgres/0129_kiro_review_policy.sql"),
    },
    SqlMigration {
        version: 130,
        name: "kiro_claude_history",
        sql: include_str!("../migrations/postgres/0130_kiro_claude_history.sql"),
    },
    SqlMigration {
        version: 131,
        name: "fallback_model_mappings",
        sql: include_str!("../migrations/postgres/0131_fallback_model_mappings.sql"),
    },
    SqlMigration {
        version: 132,
        name: "kiro_sol_pool_fallback",
        sql: include_str!("../migrations/postgres/0132_kiro_sol_pool_fallback.sql"),
    },
    SqlMigration {
        version: 133,
        name: "kiro_security_brief",
        sql: include_str!("../migrations/postgres/0133_kiro_security_brief.sql"),
    },
];

/// Return target DuckDB migrations in execution order.
pub fn duckdb_migrations() -> &'static [SqlMigration] {
    DUCKDB_MIGRATIONS
}

/// Return target Postgres migrations in execution order.
pub fn postgres_migrations() -> &'static [SqlMigration] {
    POSTGRES_MIGRATIONS
}

/// Return all DuckDB target schema SQL as one executable script.
pub fn duckdb_schema_sql() -> String {
    DUCKDB_MIGRATIONS
        .iter()
        .map(|migration| migration.sql)
        .collect::<Vec<_>>()
        .join("\n")
}

/// Run pending target Postgres migrations and record applied versions.
#[cfg(feature="postgres")]
pub async fn run_postgres_migrations(pool: &sqlx_postgres::PgPool) -> Result<()> {
    raw_sql::raw_sql(
        "CREATE TABLE IF NOT EXISTS llm_access_schema_migrations (
            version BIGINT PRIMARY KEY,
            name TEXT NOT NULL,
            applied_at_ms BIGINT NOT NULL CHECK (applied_at_ms >= 0)
        );",
    )
    .execute(pool)
    .await
    .context("failed to initialize postgres migration metadata")?;

    for migration in POSTGRES_MIGRATIONS {
        let already_applied = query_scalar::query_scalar::<_, bool>(
            "SELECT EXISTS(
                SELECT 1 FROM llm_access_schema_migrations WHERE version = $1
            )",
        )
        .bind(migration.version)
        .fetch_one(pool)
        .await
        .with_context(|| format!("failed to inspect migration {}", migration.version))?;
        if already_applied {
            continue;
        }

        let mut tx = pool
            .begin()
            .await
            .with_context(|| format!("failed to begin migration {}", migration.version))?;
        raw_sql::raw_sql(migration.sql)
            .execute(&mut *tx)
            .await
            .with_context(|| format!("failed to run migration {}", migration.version))?;
        query::query(
            "INSERT INTO llm_access_schema_migrations (version, name, applied_at_ms)
             VALUES ($1, $2, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint)",
        )
        .bind(migration.version)
        .bind(migration.name)
        .execute(&mut *tx)
        .await
        .with_context(|| format!("failed to record migration {}", migration.version))?;
        tx.commit()
            .await
            .with_context(|| format!("failed to commit migration {}", migration.version))?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, fs, path::Path};

    /// Version gaps are historical. Require strict ordering, unique numbers
    /// and a one-to-one mapping between the embedded catalog and SQL on disk.
    #[test]
    fn catalogs_cover_both_engines_in_application_order() {
        for (engine, catalog) in
            [("duckdb", super::duckdb_migrations()), ("postgres", super::postgres_migrations())]
        {
            let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("migrations")
                .join(engine);
            let mut files: BTreeSet<_> = fs::read_dir(&dir)
                .expect("migration directory")
                .map(|entry| entry.expect("migration entry").path())
                .filter(|path| path.extension().is_some_and(|ext| ext == "sql"))
                .collect();
            let mut last = 0;
            assert!(!catalog.is_empty());
            for migration in catalog {
                let path = dir.join(format!("{:04}_{}.sql", migration.version, migration.name));
                assert!(migration.version > last && files.remove(&path), "{path:?}");
                assert!(!migration.sql.trim().is_empty(), "{path:?}");
                assert_eq!(fs::read_to_string(path).expect("read SQL"), migration.sql);
                last = migration.version;
            }
            assert!(files.is_empty(), "unregistered {files:?}");
        }
    }
}
