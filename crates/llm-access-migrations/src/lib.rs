//! Versioned SQL migrations for the standalone LLM access service.

use anyhow::{Context, Result};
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
    #[test]
    fn astra_migration_seeds_four_prices_without_overwriting_existing_prices() {
        let migration = super::postgres_migrations()
            .iter()
            .find(|migration| migration.version == 78)
            .expect("Astra migration registered");
        assert!(migration
            .sql
            .contains("('codex', 'gpt-6-astra', 10.000000, 1.000000, 12.500000, 50.000000, TRUE,"));
        assert!(migration
            .sql
            .contains("ON CONFLICT (provider_type, model) DO NOTHING"));
        assert!(migration
            .sql
            .contains("WHERE codex_client_version = '0.152.0'"));
        assert!(migration
            .sql
            .contains("cache_write_input_price_per_million_usd = input_price_per_million_usd"));
        assert!(migration
            .sql
            .contains("ADD COLUMN pricing_usage JSONB NOT NULL DEFAULT '{}'"));
    }

    #[test]
    fn duckdb_migrations_drop_legacy_explicit_art_indexes() {
        let migrations = super::duckdb_migrations();

        assert_eq!(migrations.len(), 8);
        assert_eq!(migrations[0].version, 1);
        assert_eq!(migrations[0].name, "init");
        assert!(!migrations[0]
            .sql
            .contains("CREATE INDEX IF NOT EXISTS idx_usage_events"));
        assert!(!migrations[0]
            .sql
            .contains("CREATE UNIQUE INDEX IF NOT EXISTS idx_usage_events"));
        assert_eq!(migrations[1].version, 2);
        assert_eq!(migrations[1].name, "drop_explicit_art_indexes");
        assert!(migrations[1]
            .sql
            .contains("DROP INDEX IF EXISTS idx_usage_events_source_event_id"));
        assert_eq!(migrations[2].version, 3);
        assert_eq!(migrations[2].name, "proxy_traffic_rollups");
        assert!(migrations[2]
            .sql
            .contains("CREATE TABLE IF NOT EXISTS proxy_traffic_rollups_hourly"));
        assert_eq!(migrations[3].version, 4);
        assert_eq!(migrations[3].name, "usage_error_classification");
        assert!(migrations[3]
            .sql
            .contains("ADD COLUMN IF NOT EXISTS error_class"));
        assert!(migrations[3]
            .sql
            .contains("ADD COLUMN IF NOT EXISTS session_blocked"));
        assert_eq!(migrations[4].version, 5);
        assert_eq!(migrations[4].name, "usage_image_metrics");
        assert!(migrations[4]
            .sql
            .contains("ADD COLUMN IF NOT EXISTS response_image_count"));
        assert_eq!(migrations[5].version, 6);
        assert_eq!(migrations[5].name, "usage_retry_details");
        assert!(migrations[5]
            .sql
            .contains("ADD COLUMN IF NOT EXISTS same_account_retry_count"));
        assert_eq!(migrations[6].version, 7);
        assert_eq!(migrations[6].name, "usage_upstream_request");
        assert!(migrations[6]
            .sql
            .contains("ADD COLUMN IF NOT EXISTS upstream_request_headers_json"));
        assert_eq!(migrations[7].version, 8);
        assert_eq!(migrations[7].name, "usage_route_resolve");
        assert!(migrations[7]
            .sql
            .contains("ADD COLUMN IF NOT EXISTS route_resolve_ms"));
        assert!(!super::duckdb_schema_sql().contains("cdc_"));
    }

    #[test]
    fn postgres_migrations_are_file_backed_and_versioned() {
        let migrations = super::postgres_migrations();

        assert_eq!(migrations[0].version, 1);
        assert_eq!(migrations[0].name, "init");
        assert!(migrations[0]
            .sql
            .contains("CREATE TABLE IF NOT EXISTS llm_keys"));
        assert!(migrations
            .iter()
            .any(|migration| migration.sql.contains("llm_runtime_config")));
    }

    #[test]
    fn postgres_migration_42_adds_content_group_key() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 42)
            .expect("migration 42 registered");
        assert_eq!(migration.name, "moderation_content_group");
        assert!(migration
            .sql
            .contains("ADD COLUMN IF NOT EXISTS content_group_key"));
        assert!(migration
            .sql
            .contains("idx_llm_moderation_banned_sessions_content_group"));
    }

    #[test]
    fn postgres_migration_48_adds_per_key_responses_lite_toggle() {
        let migration = super::postgres_migrations()
            .iter()
            .find(|migration| migration.version == 48)
            .expect("migration 48 registered");

        assert_eq!(migration.name, "codex_responses_lite_toggle");
        assert!(migration.sql.contains("codex_responses_lite_enabled"));
        assert!(migration.sql.contains("DEFAULT TRUE"));
    }

    #[test]
    fn postgres_migration_54_adds_codex_full_request_logging_toggle() {
        let migration = super::postgres_migrations()
            .iter()
            .find(|migration| migration.version == 54)
            .expect("migration 54 registered");

        assert_eq!(migration.name, "codex_full_request_logging_toggle");
        assert!(migration.sql.contains("codex_full_request_logging_enabled"));
        assert!(migration.sql.contains("DEFAULT FALSE"));
    }

    #[test]
    fn postgres_migration_56_adds_kiro_policy_model_fallback() {
        let migration = super::postgres_migrations()
            .iter()
            .find(|migration| migration.version == 56)
            .expect("migration 56 registered");

        assert_eq!(migration.name, "kiro_policy_model_fallback");
        assert!(migration.sql.contains("kiro_policy_fallback_enabled"));
        assert!(migration.sql.contains("kiro_policy_fallback_model"));
        assert!(migration.sql.contains("DEFAULT 'claude-opus-4-6'"));
    }

    #[test]
    fn postgres_migration_61_adds_account_usage_and_model_prices() {
        let migration = super::postgres_migrations()
            .iter()
            .find(|migration| migration.version == 61)
            .expect("migration 61 registered");

        assert_eq!(migration.name, "account_model_usage_pricing");
        assert!(migration.sql.contains("llm_account_model_usage_rollups"));
        assert!(migration.sql.contains("llm_model_token_prices"));
        let expected_codex_prices = [
            ("gpt-5.6", "5.000000", "0.500000", "30.000000"),
            ("gpt-5.6-sol", "5.000000", "0.500000", "30.000000"),
            ("gpt-5.6-terra", "2.000000", "0.200000", "12.000000"),
            ("gpt-5.6-luna", "0.200000", "0.020000", "1.200000"),
            ("gpt-5.5", "5.000000", "0.500000", "30.000000"),
            ("gpt-5.4", "2.500000", "0.250000", "15.000000"),
            ("gpt-5.4-mini", "0.750000", "0.075000", "4.500000"),
            ("gpt-5.3-codex", "1.750000", "0.175000", "14.000000"),
            ("gpt-5.3-codex-spark", "1.750000", "0.175000", "14.000000"),
            ("gpt-5.2", "1.750000", "0.175000", "14.000000"),
        ];
        for (model, input, cached_input, output) in expected_codex_prices {
            let expected = format!("('codex', '{model}', {input}, {cached_input}, {output}, TRUE,");
            assert!(
                migration.sql.contains(&expected),
                "missing or incorrect default price for Codex model {model}"
            );
        }

        let codex_catalog = include_str!("../../llm-access-codex/codex_models.json");
        let catalog_gpt_models = codex_catalog.lines().filter_map(|line| {
            line.trim()
                .strip_prefix("\"slug\": \"")
                .and_then(|value| value.strip_suffix("\","))
                .filter(|model| model.starts_with("gpt-"))
        });
        for model in catalog_gpt_models {
            assert!(
                super::postgres_migrations()
                    .iter()
                    .any(|migration| migration.sql.contains(&format!("('codex', '{model}',"))),
                "missing default price for Codex catalog model {model}"
            );
        }
        assert!(migration.sql.contains("('codex', 'gpt-5.3-codex',"));
        assert!(migration.sql.contains("('codex', 'gpt-5.3-codex-spark',"));
    }

    #[test]
    fn postgres_migration_110_seeds_gpt6_sol_and_luna_prices_without_overwriting() {
        let migration = super::postgres_migrations()
            .iter()
            .find(|migration| migration.version == 110)
            .expect("migration 110 registered");

        assert_eq!(migration.name, "codex_gpt6_sol_luna_pricing");
        assert!(migration
            .sql
            .contains("('codex', 'gpt-6-sol', 2.000000, 0.200000, 2.500000, 10.000000, TRUE,"));
        assert!(migration
            .sql
            .contains("('codex', 'gpt-6-luna', 0.100000, 0.010000, 0.125000, 0.500000, TRUE,"));
        assert!(migration
            .sql
            .contains("ON CONFLICT (provider_type, model) DO NOTHING"));
    }

    #[test]
    fn postgres_migration_111_keeps_one_synced_catalog_per_provider() {
        let migration = super::postgres_migrations()
            .iter()
            .find(|migration| migration.version == 111)
            .expect("migration 111 registered");

        assert_eq!(migration.name, "upstream_model_catalogs");
        assert!(migration
            .sql
            .contains("CREATE TABLE IF NOT EXISTS llm_upstream_model_catalogs"));
        assert!(migration
            .sql
            .contains("provider_type TEXT PRIMARY KEY CHECK (provider_type IN ('codex', 'kiro'))"));
    }

    #[test]
    fn postgres_migration_72_repairs_codex_cooldown_default() {
        let migration = super::postgres_migrations()
            .iter()
            .find(|migration| migration.version == 72)
            .expect("migration 72 registered");

        assert_eq!(migration.name, "codex_upstream_error_cooldown_60_seconds");
        assert!(migration
            .sql
            .contains("ALTER COLUMN codex_upstream_error_cooldown_seconds SET DEFAULT 60"));
        assert!(migration
            .sql
            .contains("codex_upstream_error_cooldown_seconds = 600"));
    }

    #[test]
    fn postgres_migrations_register_every_postgres_file() {
        let migrations = super::postgres_migrations();
        let registered_versions = migrations
            .iter()
            .map(|migration| migration.version)
            .collect::<std::collections::BTreeSet<_>>();
        let migration_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("migrations")
            .join("postgres");
        let file_versions = std::fs::read_dir(&migration_dir)
            .expect("read postgres migrations")
            .map(|entry| {
                let path = entry.expect("migration entry").path();
                let file_name = path
                    .file_name()
                    .and_then(|value| value.to_str())
                    .expect("utf8 migration file name");
                file_name
                    .split_once('_')
                    .expect("versioned migration file name")
                    .0
                    .parse::<i64>()
                    .expect("numeric migration version")
            })
            .collect::<std::collections::BTreeSet<_>>();

        assert_eq!(registered_versions, file_versions);
    }

    #[test]
    fn postgres_migrations_include_proxy_node_overrides() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "proxy_config_node_overrides")
            .expect("proxy node override migration exists");

        assert_eq!(migration.version, 11);
        assert!(migration.sql.contains("llm_proxy_config_node_overrides"));
        assert!(migration
            .sql
            .contains("PRIMARY KEY (proxy_config_id, node_id)"));
        assert!(migration
            .sql
            .contains("REFERENCES llm_proxy_configs(proxy_config_id)"));
    }

    #[test]
    fn postgres_migrations_include_kiro_remote_media_resolution_toggle() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "kiro_remote_media_resolution")
            .expect("kiro remote media migration exists");

        assert_eq!(migration.version, 13);
        assert!(migration
            .sql
            .contains("kiro_remote_media_resolution_enabled"));
    }

    #[test]
    fn postgres_migrations_include_codex_fast_toggle() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "codex_fast_toggle")
            .expect("codex fast migration exists");

        assert_eq!(migration.version, 14);
        assert!(migration.sql.contains("codex_fast_enabled"));
        assert!(migration.sql.contains("ADD COLUMN IF NOT EXISTS"));
    }

    #[test]
    fn postgres_migrations_include_usage_catalog_tables() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "usage_catalog")
            .expect("usage catalog migration exists");

        assert_eq!(migration.version, 15);
        assert!(migration
            .sql
            .contains("CREATE TABLE IF NOT EXISTS llm_usage_segments"));
        assert!(migration
            .sql
            .contains("CREATE TABLE IF NOT EXISTS llm_usage_segment_events"));
        assert!(migration
            .sql
            .contains("CREATE TABLE IF NOT EXISTS llm_usage_segment_key_rollups"));
    }

    #[test]
    fn postgres_migrations_include_kiro_latency_routing_toggle() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "kiro_latency_routing_toggle")
            .expect("kiro latency routing migration exists");

        assert_eq!(migration.version, 17);
        assert!(migration.sql.contains("kiro_latency_routing_enabled"));
        assert!(migration.sql.contains("DEFAULT TRUE"));
    }

    #[test]
    fn postgres_migrations_include_kiro_context_usage_threshold() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "kiro_context_usage_threshold")
            .expect("kiro context usage threshold migration exists");

        assert_eq!(migration.version, 18);
        assert!(migration
            .sql
            .contains("kiro_context_usage_min_request_tokens"));
        assert!(migration.sql.contains("DEFAULT 15000"));
    }

    #[test]
    fn postgres_migrations_include_kiro_protected_content_validation_toggle() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "kiro_protected_content_validation")
            .expect("kiro protected content validation migration exists");

        assert_eq!(migration.version, 20);
        assert!(migration
            .sql
            .contains("kiro_protected_content_validation_enabled"));
        assert!(migration.sql.contains("DEFAULT FALSE"));
    }

    #[test]
    fn postgres_migrations_include_kiro_cctest_text_handling() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "kiro_cctest_text_handling")
            .expect("kiro cctest text handling migration exists");

        assert_eq!(migration.version, 21);
        assert!(migration.sql.contains("kiro_cctest_text_handling_enabled"));
        assert!(migration.sql.contains("DEFAULT FALSE"));
    }

    #[test]
    fn postgres_migrations_include_kiro_cctest_proxy_config() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "kiro_cctest_proxy_config")
            .expect("kiro cctest proxy config migration exists");

        assert_eq!(migration.version, 22);
        assert!(migration.sql.contains("kiro_cctest_proxy_base_url"));
        assert!(migration.sql.contains("kiro_cctest_proxy_api_key"));
    }

    #[test]
    fn postgres_migrations_include_codex_session_affinity_config() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "codex_session_affinity_config")
            .expect("codex session affinity config migration exists");

        assert_eq!(migration.version, 23);
        assert!(migration.sql.contains("codex_session_affinity_enabled"));
        assert!(migration
            .sql
            .contains("codex_fallback_affinity_prefix_bytes"));
    }

    #[test]
    fn postgres_migrations_include_proxy_config_traffic_snapshots() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "proxy_config_traffic_snapshots")
            .expect("proxy traffic snapshot migration exists");

        assert_eq!(migration.version, 27);
        assert!(migration
            .sql
            .contains("CREATE TABLE IF NOT EXISTS llm_proxy_config_traffic_snapshots"));
        assert!(migration
            .sql
            .contains("REFERENCES llm_proxy_configs(proxy_config_id) ON DELETE CASCADE"));
        assert!(migration.sql.contains("total_bytes BIGINT NOT NULL"));
    }

    #[test]
    fn postgres_migrations_include_codex_client_version_0142() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "codex_client_version_0142")
            .expect("codex client version migration exists");

        assert_eq!(migration.version, 28);
        assert!(migration.sql.contains("codex_client_version = '0.142.0'"));
    }

    #[test]
    fn postgres_migrations_include_codex_client_version_0144() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "codex_client_version_0144")
            .expect("Codex 0.144 client version migration exists");

        assert_eq!(migration.version, 47);
        assert!(migration.sql.contains("codex_client_version = '0.144.1'"));
        assert!(migration
            .sql
            .contains("WHERE codex_client_version = '0.142.0'"));
    }

    #[test]
    fn postgres_migrations_include_codex_client_version_0148() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "codex_client_version_0148")
            .expect("Codex 0.148 client version migration exists");

        assert_eq!(migration.version, 57);
        assert!(migration.sql.contains("codex_client_version = '0.148.0'"));
        assert!(migration
            .sql
            .contains("codex_client_version IN ('0.144.1', '0.146.0')"));
    }

    #[test]
    fn postgres_migrations_include_codex_client_version_0149() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "codex_client_version_0149")
            .expect("Codex 0.149 client version migration exists");

        assert_eq!(migration.version, 63);
        assert!(migration.sql.contains("codex_client_version = '0.149.0'"));
        assert!(migration
            .sql
            .contains("WHERE codex_client_version = '0.148.0'"));
    }

    #[test]
    fn postgres_migrations_include_codex_client_version_0150_1() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "codex_client_version_0150_1")
            .expect("Codex 0.150.1 client version migration exists");

        assert_eq!(migration.version, 69);
        assert!(migration.sql.contains("codex_client_version = '0.150.1'"));
        assert!(migration
            .sql
            .contains("WHERE codex_client_version = '0.149.0'"));
    }

    #[test]
    fn postgres_migrations_include_codex_client_version_0152() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "codex_client_version_0152")
            .expect("Codex 0.152 client version migration exists");

        assert_eq!(migration.version, 73);
        assert!(migration.sql.contains("codex_client_version = '0.152.0'"));
        assert!(migration
            .sql
            .contains("WHERE codex_client_version = '0.150.1'"));
    }

    #[test]
    fn postgres_migrations_include_codex_strict_session_rejection() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "codex_strict_session_rejection")
            .expect("codex strict session rejection migration exists");

        assert_eq!(migration.version, 29);
        assert!(migration
            .sql
            .contains("codex_strict_session_rejection_enabled"));
        assert!(migration.sql.contains("DEFAULT FALSE"));
    }

    #[test]
    fn postgres_migrations_include_codex_image_generation_toggle() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "codex_image_generation_toggle")
            .expect("codex image generation migration exists");

        assert_eq!(migration.version, 30);
        assert!(migration.sql.contains("codex_image_generation_enabled"));
        assert!(migration.sql.contains("DEFAULT FALSE"));
    }

    #[test]
    fn postgres_migrations_include_codex_image_key_usage_rollup() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "codex_image_key_usage_rollup")
            .expect("codex image key usage rollup migration exists");

        assert_eq!(migration.version, 31);
        assert!(migration.sql.contains("codex_image_usage_tokens"));
        assert!(migration.sql.contains("codex_image_usage_missing_events"));
        assert!(migration.sql.contains("codex_image_last_used_at_ms"));
    }

    #[test]
    fn postgres_migrations_include_codex_image_direct_toggle() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "codex_image_direct_toggle")
            .expect("codex image direct toggle migration exists");

        assert_eq!(migration.version, 32);
        assert!(migration
            .sql
            .contains("codex_image_direct_generation_enabled"));
        assert!(migration.sql.contains("DEFAULT TRUE"));
        assert!(migration.sql.contains("DEFAULT FALSE"));
    }

    #[test]
    fn postgres_migrations_include_anthropic_upstream_pool() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "anthropic_upstream_pool")
            .expect("anthropic upstream pool migration exists");

        assert_eq!(migration.version, 33);
        assert!(migration.sql.contains("kiro_anthropic_upstream_pool_mode"));
        assert!(migration
            .sql
            .contains("CREATE TABLE IF NOT EXISTS llm_anthropic_upstream_channels"));
        assert!(migration
            .sql
            .contains("llm_anthropic_upstream_channel_usage_rollups"));
        assert!(migration.sql.contains("DEFAULT 'disabled'"));
    }

    #[test]
    fn postgres_migrations_include_kiro_before_anthropic_pool_mode() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "kiro_before_anthropic_pool_mode")
            .expect("kiro-before-anthropic migration exists");

        assert_eq!(migration.version, 44);
        assert!(migration.sql.contains("kiro_before_anthropic"));
        assert!(migration
            .sql
            .contains("ck_llm_key_route_config_anthropic_pool_mode"));
    }

    #[test]
    fn postgres_migrations_include_kiro_model_channel_preferences() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "kiro_model_channel_preferences")
            .expect("kiro model channel preferences migration exists");

        assert_eq!(migration.version, 45);
        assert!(migration
            .sql
            .contains("kiro_model_channel_preferences_json"));
        assert!(migration.sql.contains("DEFAULT '{}'::jsonb"));
        assert!(migration
            .sql
            .contains("ck_llm_key_route_config_kiro_model_channel_preferences_object"));
    }

    #[test]
    fn postgres_migration_46_adds_reset_credit_attempt_ledger_constraints() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 46)
            .expect("migration 46 registered");

        assert_eq!(migration.name, "codex_reset_credit_attempts");
        assert!(migration
            .sql
            .contains("CREATE TABLE IF NOT EXISTS llm_codex_reset_credit_attempts"));
        assert!(migration.sql.contains("idempotency_key TEXT PRIMARY KEY"));
        assert!(migration
            .sql
            .contains("state IN ('processing', 'completed', 'retryable', 'failed')"));
        assert!(migration.sql.contains("claim_token TEXT NOT NULL"));
        assert!(migration
            .sql
            .contains("lease_expires_at_ms BIGINT NOT NULL"));
        assert!(migration
            .sql
            .contains("upstream_attempt_count BIGINT NOT NULL"));
        assert!(migration.sql.contains("actor_fingerprint TEXT NOT NULL"));
        assert!(migration.sql.contains("finished_at_ms BIGINT"));

        for forbidden in [
            ["access", "_token"].concat(),
            ["bearer", "_token"].concat(),
            ["admin", "_token"].concat(),
            ["raw", "_upstream_body"].concat(),
            ["response", "_body"].concat(),
        ] {
            assert!(!migration.sql.contains(&forbidden), "forbidden schema field: {forbidden}");
        }
    }

    #[test]
    fn postgres_migrations_include_anthropic_upstream_probe_state() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "anthropic_upstream_probe_state")
            .expect("anthropic upstream probe state migration exists");

        assert_eq!(migration.version, 34);
        assert!(migration.sql.contains("model_ids JSONB"));
        assert!(migration.sql.contains("last_models_checked_at_ms"));
        assert!(migration.sql.contains("last_test_model"));
    }

    #[test]
    fn postgres_migrations_include_per_key_moderation_toggle() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "per_key_moderation_toggle")
            .expect("per-key moderation toggle migration exists");

        assert_eq!(migration.version, 38);
        assert!(migration.sql.contains("llm_key_route_config"));
        assert!(migration.sql.contains("moderation_enabled"));
        assert!(migration.sql.contains("DEFAULT TRUE"));
    }

    #[test]
    fn postgres_migrations_include_moderation_ai_review() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "moderation_ai_review")
            .expect("moderation ai review migration exists");

        assert_eq!(migration.version, 39);
        assert!(migration
            .sql
            .contains("llm_moderation_ai_review_model_profiles"));
        assert!(migration.sql.contains("llm_moderation_ai_review_events"));
    }

    #[test]
    fn postgres_migrations_include_moderation_ai_review_prompts() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.name == "moderation_ai_review_prompts")
            .expect("moderation ai review prompts migration exists");

        assert_eq!(migration.version, 41);
        assert!(migration.sql.contains("llm_moderation_ai_review_prompts"));
    }

    #[test]
    fn postgres_migration_49_adds_ai_review_manual_api_key() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 49)
            .expect("migration 49 registered");

        assert_eq!(migration.name, "ai_review_manual_api_key");
        assert!(migration
            .sql
            .contains("llm_moderation_ai_review_model_profiles"));
        assert!(migration
            .sql
            .contains("ADD COLUMN IF NOT EXISTS api_key TEXT"));
    }

    #[test]
    fn postgres_migration_50_adds_codex_upstream_error_cooldown() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 50)
            .expect("migration 50 registered");

        assert_eq!(migration.name, "codex_upstream_error_cooldown");
        assert!(migration
            .sql
            .contains("codex_upstream_error_cooldown_seconds"));
        assert!(migration.sql.contains("BETWEEN 0 AND 604800"));
    }

    #[test]
    fn postgres_migration_51_adds_account_rpm_limits() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 51)
            .expect("migration 51 registered");

        assert_eq!(migration.name, "account_rpm_limits");
        assert!(migration.sql.contains("request_rpm_limit"));
        assert!(migration.sql.contains("llm_kiro_accounts"));
        assert!(migration.sql.contains("llm_anthropic_upstream_channels"));
    }

    #[test]
    fn postgres_migration_52_adds_anthropic_cache_hit_rate_limits() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 52)
            .expect("migration 52 registered");

        assert_eq!(migration.name, "anthropic_cache_hit_rate_limits");
        assert!(migration.sql.contains("cache_hit_rate_limits JSONB"));
        assert!(migration.sql.contains("DEFAULT '[]'::jsonb"));
        assert!(migration
            .sql
            .contains("jsonb_typeof(cache_hit_rate_limits) = 'array'"));
    }

    #[test]
    fn postgres_migration_53_adds_moderation_allowlist() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 53)
            .expect("migration 53 registered");

        assert_eq!(migration.name, "moderation_allowlist");
        assert!(migration
            .sql
            .contains("CREATE TABLE IF NOT EXISTS llm_moderation_allowlist_keywords"));
        assert!(migration.sql.contains("keyword TEXT NOT NULL UNIQUE"));
    }

    #[test]
    fn postgres_migration_58_replaces_legacy_kiro_thinking_defenses() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 58)
            .expect("migration 58 registered");

        assert_eq!(migration.name, "kiro_thinking_guard");
        assert!(migration.sql.contains("kiro_thinking_guard_enabled"));
        assert!(migration
            .sql
            .contains("DROP COLUMN IF EXISTS kiro_protected_content_validation_enabled"));
        assert!(migration.sql.contains("kiro_thinking_guard_codex_key_id"));
        assert!(migration.sql.contains("kiro_thinking_guard_keywords_json"));
        assert!(migration
            .sql
            .contains("ADD COLUMN IF NOT EXISTS kiro_thinking_guard_codex_key_id"));
        assert!(migration.sql.contains("FROM pg_constraint"));
    }

    #[test]
    fn postgres_migration_59_adds_codex_account_installation_id() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 59)
            .expect("migration 59 registered");

        assert_eq!(migration.name, "codex_account_installation_id");
        assert!(migration.sql.contains("installation_id UUID"));
        assert!(migration.sql.contains("gen_random_uuid()"));
        assert!(migration.sql.contains("SET NOT NULL"));
        assert!(migration
            .sql
            .contains("idx_llm_codex_accounts_installation_id"));
    }

    #[test]
    fn postgres_migration_60_adds_kiro_upstream_headers_timeout() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 60)
            .expect("migration 60 registered");

        assert_eq!(migration.name, "kiro_upstream_headers_timeout");
        assert!(migration.sql.contains("kiro_upstream_headers_timeout_ms"));
        assert!(migration.sql.contains("DEFAULT 60000"));
        assert!(migration.sql.contains("BETWEEN 1000 AND 300000"));
    }

    #[test]
    fn postgres_migration_64_tightens_kiro_stream_timeouts() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 64)
            .expect("migration 64 registered");

        assert_eq!(migration.name, "kiro_stream_timeouts");
        assert!(migration.sql.contains("kiro_stream_idle_timeout_ms"));
        assert!(migration.sql.contains("DEFAULT 30000"));
        assert!(migration
            .sql
            .contains("kiro_upstream_headers_timeout_ms SET DEFAULT 30000"));
        assert!(migration
            .sql
            .contains("kiro_upstream_headers_timeout_ms = 60000"));
    }

    #[test]
    fn postgres_migration_65_relaxes_kiro_stream_idle_timeout() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 65)
            .expect("migration 65 registered");

        assert_eq!(migration.name, "kiro_stream_idle_timeout_90s");
        assert!(migration.sql.contains("SET DEFAULT 90000"));
        assert!(migration
            .sql
            .contains("kiro_stream_idle_timeout_ms = 30000"));
    }

    #[test]
    fn postgres_migration_66_adds_kiro_auth_refresh_concurrency() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 66)
            .expect("migration 66 registered");

        assert_eq!(migration.name, "kiro_auth_refresh_concurrency");
        assert!(migration.sql.contains("kiro_auth_refresh_max_concurrency"));
        assert!(migration
            .sql
            .contains("kiro_auth_refresh_per_proxy_max_concurrency"));
        assert!(migration.sql.contains("DEFAULT 8"));
        assert!(migration.sql.contains("DEFAULT 1"));
    }

    #[test]
    fn postgres_migration_67_adds_dispatch_cache_budget() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 67)
            .expect("migration 67 registered");
        assert_eq!(migration.name, "dispatch_cache_budget");
        assert!(migration.sql.contains("dispatch_cache_max_bytes"));
        assert!(migration.sql.contains("DEFAULT 67108864"));
    }

    #[test]
    fn postgres_migration_68_adds_codex_usage_pre_subtraction() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 68)
            .expect("migration 68 registered");
        assert_eq!(migration.name, "codex_usage_pre_subtraction");
        assert!(migration
            .sql
            .contains("codex_usage_pre_subtraction_enabled"));
        assert!(migration.sql.contains("DEFAULT 3560"));
    }

    #[test]
    fn postgres_migration_70_adds_cursor_acp_tables() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 70)
            .expect("migration 70 registered");
        assert_eq!(migration.name, "cursor_acp");
        assert!(migration.sql.contains("llm_cursor_acp_runtime"));
        assert!(migration.sql.contains("llm_cursor_acp_sessions"));
        assert!(migration.sql.contains("'cursor'"));
    }

    #[test]
    fn postgres_migration_71_adds_cursor_account_pool() {
        let migrations = super::postgres_migrations();
        let migration = migrations
            .iter()
            .find(|migration| migration.version == 71)
            .expect("migration 71 registered");
        assert_eq!(migration.name, "cursor_accounts");
        assert!(migration.sql.contains("llm_cursor_accounts"));
        assert!(migration.sql.contains("auth_json"));
        assert!(migration
            .sql
            .contains("idx_llm_cursor_accounts_one_selected"));
        assert!(migration.sql.contains("ADD COLUMN IF NOT EXISTS selected"));
    }

    #[test]
    fn postgres_migration_74_moves_cursor_to_shared_policy_tables() {
        let migration = super::postgres_migrations()
            .iter()
            .find(|migration| migration.version == 74)
            .expect("migration 74 registered");
        assert_eq!(migration.name, "cursor_shared_control_plane");
        assert!(migration.sql.contains("request_max_concurrency"));
        assert!(migration.sql.contains("request_rpm_limit"));
        assert!(migration.sql.contains("upstream_provider"));
        assert!(migration.sql.contains("llm_keys_provider_type_check"));
        assert!(migration
            .sql
            .contains("llm_account_groups_provider_type_check"));
        assert!(migration
            .sql
            .contains("DROP TABLE IF EXISTS llm_cursor_acp_runtime"));
        assert!(migration
            .sql
            .contains("DROP TABLE IF EXISTS llm_cursor_acp_sessions"));
        assert!(migration.sql.contains("'cursor'"));
    }

    #[test]
    fn postgres_migration_75_adds_cursor_upstream_snapshot() {
        let migration = super::postgres_migrations()
            .iter()
            .find(|migration| migration.version == 75)
            .expect("migration 75 registered");
        assert_eq!(migration.name, "cursor_upstream_snapshot");
        assert!(migration.sql.contains("upstream_snapshot_json"));
        assert!(migration.sql.contains("upstream_snapshot_at_ms"));
        assert!(migration.sql.contains("upstream_snapshot_error"));
    }

    #[test]
    fn postgres_migration_76_adds_cursor_usage_pricing() {
        let migration = super::postgres_migrations()
            .iter()
            .find(|migration| migration.version == 76)
            .expect("migration 76 registered");
        assert_eq!(migration.name, "cursor_usage_pricing");
        assert!(migration.sql.contains("'claude-fable-5-1', ARRAY["));
        assert!(migration.sql.contains("'-thinking-max'"));
        assert!(migration.sql.contains("'composer-2.5-fast', ARRAY['']"));
        assert!(migration.sql.contains("'cursor-grok-4.6', ARRAY["));
        assert!(migration.sql.contains("'-xhigh-fast'"));
        assert!(migration.sql.contains("'gpt-5.6-sol', ARRAY["));
        assert!(migration.sql.contains("'gpt-5.5', ARRAY["));
        assert!(migration.sql.contains("12.500000, 1.250000, 75.000000"));
        assert!(migration.sql.contains("'claude-4.6-sonnet', ARRAY["));
        assert!(migration.sql.contains("'gemini-3.7-flash', ARRAY["));
        assert!(migration.sql.contains("'kimi-k3', ARRAY["));
        assert!(migration.sql.contains("'glm-5.2', ARRAY["));
        assert!(migration
            .sql
            .contains("CROSS JOIN LATERAL unnest(suffixes) AS variants(suffix)"));
        assert!(migration
            .sql
            .contains("ON CONFLICT (provider_type, model) DO NOTHING"));
    }

    #[test]
    fn postgres_migration_77_adds_moderation_fallback() {
        let migration = super::postgres_migrations()
            .iter()
            .find(|migration| migration.version == 77)
            .expect("migration 77 registered");
        assert_eq!(migration.name, "moderation_fallback");
        assert!(migration.sql.contains("moderation_fallback_enabled"));
        assert!(migration.sql.contains("http://127.0.0.1:19090"));
        assert!(migration.sql.contains("moderation_fallback_api_key"));
        assert!(migration.sql.contains("DEFAULT 'grok-4.6'"));
    }
}
