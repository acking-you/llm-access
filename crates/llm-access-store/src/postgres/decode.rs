//! Postgres row -> record/admin-view decoders. Pure functions over `PgRow`
//! and the parent module's row structs.

use anyhow::Context;
use llm_access_core::store::{
    self as core_store, AdminAccountGroup, AdminKey, AdminKiroKeyCandidateCreditSummary,
    AdminProxyConfig, AdminProxyEndpointCheck, AdminSponsorRequest, AdminTokenRequest,
    PublicUsageLookupKey,
};

use super::{
    json::{decode_optional_json, non_negative_i64_to_u64},
    KiroAdminAccountListRow, PgRow, ProxyEndpointCheckRow,
};
use crate::records::{
    KeyBundle, KeyRecord, KeyRouteConfig, KeyUsageRollup, KiroAccountRecord, RuntimeConfigRecord,
};

pub fn decode_runtime_config_row(row: PgRow) -> anyhow::Result<RuntimeConfigRecord> {
    Ok(RuntimeConfigRecord {
        fallback_services: serde_json::from_str(row.get::<_, &str>("fallback_services_json"))
            .context("decode fallback services")?,
        fallback_model_mappings: serde_json::from_str(row.get::<_, &str>("fallback_model_mappings_json"))
            .context("decode fallback model mappings")?,
        id: row.get("id"),
        auth_cache_ttl_seconds: row.get("auth_cache_ttl_seconds"),
        max_request_body_bytes: row.get("max_request_body_bytes"),
        account_failure_retry_limit: row.get("account_failure_retry_limit"),
        kiro_channel_max_concurrency: row.get("kiro_channel_max_concurrency"),
        kiro_channel_min_start_interval_ms: row.get("kiro_channel_min_start_interval_ms"),
        kiro_status_refresh_min_interval_seconds: row.get("kiro_status_refresh_min_interval_seconds"),
        kiro_status_refresh_max_interval_seconds: row.get("kiro_status_refresh_max_interval_seconds"),
        kiro_status_account_jitter_max_seconds: row.get("kiro_status_account_jitter_max_seconds"),
        usage_event_flush_batch_size: row.get("usage_event_flush_batch_size"),
        usage_event_flush_interval_seconds: row.get("usage_event_flush_interval_seconds"),
        usage_event_flush_max_buffer_bytes: row.get("usage_event_flush_max_buffer_bytes"),
        duckdb_usage_memory_limit_mib: row.get("duckdb_usage_memory_limit_mib"),
        duckdb_usage_checkpoint_threshold_mib: row.get("duckdb_usage_checkpoint_threshold_mib"),
        usage_analytics_retention_days: row.get("usage_analytics_retention_days"),
        usage_journal_enabled: row.get("usage_journal_enabled"),
        usage_journal_max_file_bytes: row.get("usage_journal_max_file_bytes"),
        usage_journal_max_file_age_ms: row.get("usage_journal_max_file_age_ms"),
        usage_journal_max_files: row.get("usage_journal_max_files"),
        usage_journal_block_target_uncompressed_bytes: row.get("usage_journal_block_target_uncompressed_bytes"),
        usage_journal_block_max_events: row.get("usage_journal_block_max_events"),
        usage_journal_fsync_interval_ms: row.get("usage_journal_fsync_interval_ms"),
        usage_journal_zstd_level: row.get("usage_journal_zstd_level"),
        usage_journal_consumer_lease_ms: row.get("usage_journal_consumer_lease_ms"),
        usage_journal_delete_bad_files: row.get::<_, i64>("usage_journal_delete_bad_files") != 0,
        usage_query_bind_addr: row.get("usage_query_bind_addr"),
        usage_query_base_url: row.get("usage_query_base_url"),
        usage_event_maintenance_enabled: row.get("usage_event_maintenance_enabled"),
        usage_event_maintenance_interval_seconds: row.get("usage_event_maintenance_interval_seconds"),
        usage_event_detail_retention_days: row.get("usage_event_detail_retention_days"),
        kiro_cache_kmodels_json: row.get("kiro_cache_kmodels_json"),
        kiro_billable_model_multipliers_json: row.get("kiro_billable_model_multipliers_json"),
        kiro_cache_policy_json: row.get("kiro_cache_policy_json"),
        kiro_context_usage_min_request_tokens: row.get("kiro_context_usage_min_request_tokens"),
        kiro_compact_trigger_tokens: row.get("kiro_compact_trigger_tokens"),
        kiro_prefix_cache_mode: row.get("kiro_prefix_cache_mode"),
        kiro_prefix_cache_max_tokens: row.get("kiro_prefix_cache_max_tokens"),
        kiro_prefix_cache_entry_ttl_seconds: row.get("kiro_prefix_cache_entry_ttl_seconds"),
        kiro_conversation_anchor_max_entries: row.get("kiro_conversation_anchor_max_entries"),
        kiro_conversation_anchor_ttl_seconds: row.get("kiro_conversation_anchor_ttl_seconds"),
        kiro_review_key_id: row.get("kiro_thinking_guard_codex_key_id"),
        kiro_thinking_guard_keywords_json: row.get("kiro_thinking_guard_keywords_json"),
        updated_at_ms: row.get("updated_at_ms"),
        kiro_cache_snapshot_enabled: row.get("kiro_cache_snapshot_enabled"),
        kiro_cache_snapshot_interval_seconds: row.get("kiro_cache_snapshot_interval_seconds"),
        kiro_cache_snapshot_ttl_seconds: row.get("kiro_cache_snapshot_ttl_seconds"),
        kiro_cache_snapshot_max_tokens: row.get("kiro_cache_snapshot_max_tokens"),
        kiro_cache_snapshot_max_anchor_entries: row.get("kiro_cache_snapshot_max_anchor_entries"),
        kiro_thinking_guard_timeout_ms: row.get("kiro_thinking_guard_timeout_ms"),
        kiro_thinking_guard_identity_response_zh: row.get("kiro_thinking_guard_identity_response_zh"),
        kiro_thinking_guard_identity_response_en: row.get("kiro_thinking_guard_identity_response_en"),
        kiro_thinking_guard_refusal_response_zh: row.get("kiro_thinking_guard_refusal_response_zh"),
        kiro_thinking_guard_refusal_response_en: row.get("kiro_thinking_guard_refusal_response_en"),
        kiro_upstream_headers_timeout_ms: row.get("kiro_upstream_headers_timeout_ms"),
        kiro_stream_idle_timeout_ms: row.get("kiro_stream_idle_timeout_ms"),
        kiro_rate_limit_cooldown_seconds: row.get("kiro_rate_limit_cooldown_seconds"),
        kiro_auth_refresh_max_concurrency: row.get("kiro_auth_refresh_max_concurrency"),
        kiro_auth_refresh_per_proxy_max_concurrency: row.get("kiro_auth_refresh_per_proxy_max_concurrency"),
        dispatch_cache_max_bytes: row.get("dispatch_cache_max_bytes"),
        moderation_fallback_base_url: row.get("moderation_fallback_base_url"),
        moderation_fallback_api_key: row.get("moderation_fallback_api_key"),
        moderation_fallback_model: row.get("moderation_fallback_model"),
        global_request_rpm_limit: row.get("global_request_rpm_limit"),
        moderation_fallback_additional_targets: serde_json::from_str::<Vec<core_store::ModerationFallbackTarget>>(row.get::<_, &str>("moderation_fallback_additional_targets_json"))
            .context("decode moderation fallback targets")?.into_iter().filter(|t| t.provider_type==core_store::PROVIDER_CURSOR).collect(),
    })
}

/// Read old failover records without dispatching retired pools. Unknown graph
/// nodes are removed only at the storage boundary. A broken chain is disabled
/// as a unit so removal cannot silently reroute traffic to another service.
pub(super) fn decode_fallback(
    raw: &str,
    review: Option<&str>,
) -> anyhow::Result<core_store::FallbackConfig> {
    let mut policy: core_store::FallbackConfig =
        serde_json::from_str(raw).context("decode stored fallback policy")?;
    super::review_policy::restore(&mut policy, review)?;
    policy
        .targets
        .retain(|target| target.provider_type == core_store::PROVIDER_CURSOR);
    if let Some(graph) = policy.graph.as_mut() {
        for stage in &mut graph.stages {
            stage.nodes.retain_mut(|node| {
                if !matches!(node.provider_type.as_str(), "kiro" | "custom" | "cursor") {
                    return false;
                }
                if let Some(routing) = node.managed_routing.as_mut() {
                    routing
                        .routes
                        .retain(|route| matches!(route.provider.as_str(), "cursor" | "grok"));
                    if routing.routes.is_empty() {
                        return false;
                    }
                }
                true
            });
        }
        if graph.validate().is_err() {
            policy.graph = None;
            policy.targets.clear();
        }
    }
    if policy.graph.is_none() && policy.targets.is_empty() {
        policy.enabled = false;
        policy.targets = core_store::FallbackConfig::default().targets;
    }
    Ok(policy)
}

fn decode_key_bundle(row: &PgRow) -> anyhow::Result<KeyBundle> {
    let key_id: String = row.get("key_id");
    let credit_total_raw: String = row.get("credit_total");
    let credit_total = credit_total_raw
        .parse::<f64>()
        .with_context(|| format!("parse key rollup credit_total `{credit_total_raw}`"))?;
    Ok(KeyBundle {
        key: KeyRecord {
            key_id: key_id.clone(),
            name: row.get("name"),
            secret: row.get("secret"),
            key_hash: row.get("key_hash"),
            status: row.get("status"),
            provider_type: row.get("provider_type"),
            protocol_family: row.get("protocol_family"),
            public_visible: row.get("public_visible"),
            quota_billable_limit: row.get("quota_billable_limit"),
            created_at_ms: row.get("created_at_ms"),
            updated_at_ms: row.get("updated_at_ms"),
        },
        route: KeyRouteConfig {
            key_id: key_id.clone(),
            route_strategy: row.get("route_strategy"),
            fixed_account_name: row.get("fixed_account_name"),
            auto_account_names_json: row.get("auto_account_names_json"),
            account_group_id: row.get("account_group_id"),
            preferred_pool_strategy: row
                .try_get_optional_string("preferred_pool_strategy")?
                .unwrap_or_else(core_store::default_kiro_pool_strategy),
            model_name_map_json: row.get("model_name_map_json"),
            kiro_model_group_preferences_json: row
                .try_get_optional_string("kiro_model_group_preferences_json")?
                .or_else(|| Some("{}".to_string())),
            kiro_model_channel_preferences_json: row
                .try_get_optional_string("kiro_model_channel_preferences_json")?
                .or_else(|| Some("{}".to_string())),
            request_max_concurrency: row.get("request_max_concurrency"),
            request_min_start_interval_ms: row.get("request_min_start_interval_ms"),
            moderation_enabled: row.get_optional_bool("moderation_enabled").unwrap_or(true),
            reasoning_mode: core_store::KeyReasoningMode::parse(
                row.try_get_optional_string("reasoning_mode")?
                    .as_deref()
                    .unwrap_or("default"),
            )
            .context("decode Kiro reasoning mode")?,
            reasoning_effort: core_store::KeyReasoningEffort::parse(
                row.try_get_optional_string("reasoning_effort")?
                    .as_deref()
                    .unwrap_or("medium"),
            )
            .context("decode key reasoning effort")?,
            cursor_cache_hit_rate_bps: row
                .try_get_optional_string("cursor_cache_hit_rate_bps")?
                .as_deref()
                .unwrap_or("8000")
                .parse()
                .context("decode Cursor cache rate")?,
            fallback: decode_fallback(row.get("fallback"), row.get("kiro_review_policy"))?,
            moderation_fallback_enabled: row
                .get_optional_bool("moderation_fallback_enabled")
                .unwrap_or(false),
            full_request_logging_enabled: row
                .get_optional_bool("full_request_logging_enabled")
                .unwrap_or(false),
            kiro_request_validation_enabled: row.get::<_, Option<bool>>("kiro_request_validation_enabled").unwrap_or(false),
            kiro_cache_estimation_enabled: row.get::<_, Option<bool>>("kiro_cache_estimation_enabled").unwrap_or(false),
            kiro_zero_cache_debug_enabled: row.get::<_, Option<bool>>("kiro_zero_cache_debug_enabled").unwrap_or(false),
            kiro_full_request_logging_enabled: row.get::<_, Option<bool>>("kiro_full_request_logging_enabled").unwrap_or(false),
            kiro_policy_fallback_enabled: row
                .get_optional_bool("kiro_policy_fallback_enabled")
                .unwrap_or(false),
            kiro_policy_fallback_model: row
                .try_get_optional_string("kiro_policy_fallback_model")?
                .unwrap_or_else(core_store::default_kiro_policy_fallback_model),
            kiro_remote_media_resolution_enabled: row.get::<_, Option<bool>>("kiro_remote_media_resolution_enabled").unwrap_or(false),
            kiro_latency_routing_enabled: row
                .get_optional_bool("kiro_latency_routing_enabled")
                .unwrap_or(true),
            kiro_context_compaction_enabled: row
                .get_optional_bool("kiro_context_compaction_enabled")
                .unwrap_or(false),
            kiro_claude_auto_approve_enabled: row
                .get_optional_bool("kiro_claude_auto_approve_enabled")
                .unwrap_or(false),
            kiro_image_pruning_enabled: row
                .get_optional_bool("kiro_image_pruning_enabled")
                .unwrap_or(false),
            kiro_low_load_routing_enabled: row
                .get_optional_bool("kiro_low_load_routing_enabled")
                .unwrap_or(true),
            kiro_thinking_guard_enabled: row
                .get_optional_bool("kiro_thinking_guard_enabled")
                .unwrap_or(false),
            kiro_cache_policy_override_json: row.get("kiro_cache_policy_override_json"),
            kiro_billable_model_multipliers_override_json: row.get("kiro_billable_model_multipliers_override_json"),
            kiro_anthropic_upstream_pool_mode: core_store::canonical_anthropic_upstream_pool_mode(
                row.try_get_optional_string("kiro_anthropic_upstream_pool_mode")?
                    .as_deref(),
            ),
        },
        rollup: KeyUsageRollup {
            key_id,
            input_uncached_tokens: row.get("input_uncached_tokens"),
            input_cached_tokens: row.get("input_cached_tokens"),
            output_tokens: row.get("output_tokens"),
            billable_tokens: row.get("billable_tokens"),
            credit_total,
            credit_missing_events: row.get("credit_missing_events"),
            last_used_at_ms: row.get("last_used_at_ms"),
            updated_at_ms: row.get("rollup_updated_at_ms"),
        },
    })
}

pub fn decode_key_bundle_row(row: PgRow) -> anyhow::Result<KeyBundle> {
    decode_key_bundle(&row)
}

pub fn admin_key_from_bundle(bundle: &KeyBundle) -> AdminKey {
    let quota = bundle.key.quota_billable_limit.max(0) as u64;
    let billable = bundle.rollup.billable_tokens.max(0) as u64;
    AdminKey {
        id: bundle.key.key_id.clone(),
        name: bundle.key.name.clone(),
        secret: bundle.key.secret.clone(),
        key_hash: bundle.key.key_hash.clone(),
        status: bundle.key.status.clone(),
        provider_type: bundle.key.provider_type.clone(),
        public_visible: bundle.key.public_visible,
        quota_billable_limit: quota,
        usage_input_uncached_tokens: bundle.rollup.input_uncached_tokens.max(0) as u64,
        usage_input_cached_tokens: bundle.rollup.input_cached_tokens.max(0) as u64,
        usage_output_tokens: bundle.rollup.output_tokens.max(0) as u64,
        usage_credit_total: bundle.rollup.credit_total,
        usage_credit_missing_events: bundle.rollup.credit_missing_events.max(0) as u64,
        remaining_billable: (quota as i64).saturating_sub(billable as i64),
        last_used_at: bundle.rollup.last_used_at_ms,
        created_at: bundle.key.created_at_ms,
        updated_at: bundle.key.updated_at_ms,
        route_strategy: bundle.route.route_strategy.clone(),
        account_group_id: bundle.route.account_group_id.clone(),
        fixed_account_name: bundle.route.fixed_account_name.clone(),
        auto_account_names: decode_optional_json(bundle.route.auto_account_names_json.as_deref()),
        preferred_pool_strategy: bundle.route.preferred_pool_strategy.clone(),
        model_name_map: decode_optional_json(bundle.route.model_name_map_json.as_deref()),
        kiro_model_group_preferences: decode_optional_json(
            bundle.route.kiro_model_group_preferences_json.as_deref(),
        )
        .unwrap_or_default(),
        kiro_model_channel_preferences: decode_optional_json(
            bundle.route.kiro_model_channel_preferences_json.as_deref(),
        )
        .unwrap_or_default(),
        request_max_concurrency: bundle
            .route
            .request_max_concurrency
            .and_then(non_negative_i64_to_u64),
        request_min_start_interval_ms: bundle
            .route
            .request_min_start_interval_ms
            .and_then(non_negative_i64_to_u64),
        moderation_enabled: bundle.route.moderation_enabled,
        moderation_fallback_enabled: bundle.route.moderation_fallback_enabled,
        fallback: bundle.route.fallback.clone(),
        cursor_cache_hit_rate_bps: bundle.route.cursor_cache_hit_rate_bps,
        reasoning_effort: bundle.route.reasoning_effort,
        reasoning_mode: bundle.route.reasoning_mode,
        full_request_logging_enabled: bundle.route.full_request_logging_enabled,
        kiro_request_validation_enabled: bundle.route.kiro_request_validation_enabled,
        kiro_cache_estimation_enabled: bundle.route.kiro_cache_estimation_enabled,
        kiro_zero_cache_debug_enabled: bundle.route.kiro_zero_cache_debug_enabled,
        kiro_full_request_logging_enabled: bundle.route.kiro_full_request_logging_enabled,
        kiro_policy_fallback_enabled: bundle.route.kiro_policy_fallback_enabled,
        kiro_policy_fallback_model: bundle.route.kiro_policy_fallback_model.clone(),
        kiro_remote_media_resolution_enabled: bundle.route.kiro_remote_media_resolution_enabled,
        kiro_latency_routing_enabled: bundle.route.kiro_latency_routing_enabled,
        kiro_thinking_guard_enabled: bundle.route.kiro_thinking_guard_enabled,
        kiro_context_compaction_enabled: bundle.route.kiro_context_compaction_enabled,
        kiro_claude_auto_approve_enabled: bundle.route.kiro_claude_auto_approve_enabled,
        kiro_image_pruning_enabled: bundle.route.kiro_image_pruning_enabled,
        kiro_low_load_routing_enabled: bundle.route.kiro_low_load_routing_enabled,
        kiro_cache_policy_override_json: bundle.route.kiro_cache_policy_override_json.clone(),
        kiro_billable_model_multipliers_override_json: bundle
            .route
            .kiro_billable_model_multipliers_override_json
            .clone(),
        kiro_anthropic_upstream_pool_mode: bundle.route.kiro_anthropic_upstream_pool_mode.clone(),
        effective_kiro_cache_policy_json: bundle
            .route
            .kiro_cache_policy_override_json
            .clone()
            .unwrap_or_else(core_store::default_kiro_cache_policy_json),
        uses_global_kiro_cache_policy: bundle.route.kiro_cache_policy_override_json.is_none(),
        effective_kiro_billable_model_multipliers_json: bundle
            .route
            .kiro_billable_model_multipliers_override_json
            .clone()
            .unwrap_or_else(core_store::default_kiro_billable_model_multipliers_json),
        uses_global_kiro_billable_model_multipliers: bundle
            .route
            .kiro_billable_model_multipliers_override_json
            .is_none(),
        kiro_candidate_credit_summary: None,
    }
}

fn decode_kiro_candidate_credit_summary_row(row: &PgRow) -> AdminKiroKeyCandidateCreditSummary {
    AdminKiroKeyCandidateCreditSummary {
        candidate_count: row.get::<_, i64>("candidate_count").max(0) as usize,
        enabled_candidate_count: row.get::<_, i64>("enabled_candidate_count").max(0) as usize,
        disabled_candidate_count: row.get::<_, i64>("disabled_candidate_count").max(0) as usize,
        preferred_pool_candidate_count: row.get::<_, i64>("preferred_pool_candidate_count").max(0)
            as usize,
        loaded_balance_count: row.get::<_, i64>("loaded_balance_count").max(0) as usize,
        missing_balance_count: row.get::<_, i64>("missing_balance_count").max(0) as usize,
        total_limit: row.get("total_limit"),
        total_remaining: row.get("total_remaining"),
    }
}

pub fn decode_kiro_admin_key_row(row: PgRow) -> anyhow::Result<AdminKey> {
    let bundle = decode_key_bundle(&row)?;
    let mut key = admin_key_from_bundle(&bundle);
    key.kiro_candidate_credit_summary = Some(decode_kiro_candidate_credit_summary_row(&row));
    Ok(key)
}

pub fn decode_admin_account_group_row(row: PgRow) -> anyhow::Result<AdminAccountGroup> {
    let account_names_json: String = row.get(3);
    let account_names = serde_json::from_str::<Vec<String>>(&account_names_json)
        .with_context(|| format!("decode account_names_json `{account_names_json}`"))?;
    Ok(AdminAccountGroup {
        id: row.get(0),
        provider_type: row.get(1),
        name: row.get(2),
        account_names,
        created_at: row.get(4),
        updated_at: row.get(5),
    })
}

pub fn decode_admin_proxy_config_row(row: PgRow) -> AdminProxyConfig {
    AdminProxyConfig {
        id: row.get(0),
        name: row.get(1),
        proxy_url: row.get(2),
        proxy_username: row.get(3),
        proxy_password: row.get(4),
        status: row.get(5),
        created_at: row.get(6),
        updated_at: row.get(7),
        scope_node_id: None,
        effective_source: "core".to_string(),
        has_node_override: false,
        can_edit_slot_metadata: true,
        latest_kiro_check: None,
        latest_cursor_check: None,
        latest_opencode_check: None,
        traffic_snapshot: None,
    }
}

pub fn decode_proxy_endpoint_check_row(row: PgRow) -> ProxyEndpointCheckRow {
    let status_code = row
        .get::<_, Option<i32>>(4)
        .and_then(|value| u16::try_from(value).ok());
    ProxyEndpointCheckRow {
        proxy_config_id: row.get(0),
        provider_type: row.get(1),
        check: AdminProxyEndpointCheck {
            target_url: row.get(2),
            reachable: row.get(3),
            status_code,
            latency_ms: row.get(5),
            error_message: row.get(6),
            checked_at: row.get(7),
        },
    }
}


pub fn decode_kiro_account_row(row: PgRow) -> KiroAccountRecord {
    KiroAccountRecord {
        account_name: row.get(0),
        auth_method: row.get(1),
        account_id: row.get(2),
        profile_arn: row.get(3),
        user_id: row.get(4),
        status: row.get(5),
        auth_json: row.get(6),
        max_concurrency: row.get(7),
        rpm_limit: row.get(8),
        min_start_interval_ms: row.get(9),
        proxy_config_id: row.get(10),
        last_refresh_at_ms: row.get(11),
        last_error: row.get(12),
        created_at_ms: row.get(13),
        updated_at_ms: row.get(14),
    }
}


pub fn decode_kiro_admin_account_list_row(row: PgRow) -> anyhow::Result<KiroAdminAccountListRow> {
    Ok(KiroAdminAccountListRow {
        account_name: row.get(0),
        auth_method: row.get(1),
        profile_arn: row.get(2),
        user_id: row.get(3),
        status: row.get(4),
        provider: row.get(5),
        email: row.get(6),
        expires_at: row.get(7),
        auth_profile_arn: row.get(8),
        has_refresh_token: row.get(9),
        disabled_json: row.get(10),
        disabled_reason: row.get(11),
        source: row.get(12),
        source_db_path: row.get(13),
        last_imported_at: row.get(14),
        subscription_title: row.get(15),
        region: row.get(16),
        auth_region: row.get(17),
        api_region: row.get(18),
        machine_id: row.get(19),
        max_concurrency: row.get(20),
        auth_max_concurrency: row.get(21),
        rpm_limit: row.get(22),
        min_start_interval_ms: row.get(23),
        auth_min_start_interval_ms: row.get(24),
        minimum_remaining_credits_before_block: row.get(25),
        manual_usage_limit: row
            .get::<_, Option<f64>>("manual_usage_limit")
            .and_then(super::normalize_manual_usage_limit),
        pool_strategy: row
            .try_get_optional_string("pool_strategy")?
            .unwrap_or_else(core_store::default_kiro_pool_strategy),
        proxy_mode: row.get("proxy_mode"),
        proxy_config_id: row.get("proxy_config_id"),
        auth_proxy_config_id: row.get("auth_proxy_config_id"),
        proxy_url: row.get("proxy_url"),
        last_error: row.get("last_error"),
    })
}

pub fn decode_public_usage_lookup_row(row: PgRow) -> anyhow::Result<PublicUsageLookupKey> {
    let credit_total_raw: String = row.get(10);
    let usage_credit_total = credit_total_raw
        .parse::<f64>()
        .with_context(|| format!("parse usage credit_total `{credit_total_raw}`"))?;
    Ok(PublicUsageLookupKey {
        key_id: row.get(0),
        key_name: row.get(1),
        provider_type: row.get(2),
        status: row.get(3),
        public_visible: row.get(4),
        quota_billable_limit: row.get::<_, i64>(5).max(0) as u64,
        usage_input_uncached_tokens: row.get::<_, i64>(6).max(0) as u64,
        usage_input_cached_tokens: row.get::<_, i64>(7).max(0) as u64,
        usage_output_tokens: row.get::<_, i64>(8).max(0) as u64,
        usage_billable_tokens: row.get::<_, i64>(9).max(0) as u64,
        usage_credit_total,
        usage_credit_missing_events: row.get::<_, i64>(11).max(0) as u64,
        last_used_at_ms: row.get(12),
    })
}

pub fn decode_admin_token_request_row(row: PgRow) -> AdminTokenRequest {
    AdminTokenRequest {
        request_id: row.get(0),
        requester_email: row.get(1),
        requested_quota_billable_limit: row.get::<_, i64>(2).max(0) as u64,
        request_reason: row.get(3),
        frontend_page_url: row.get(4),
        status: row.get(5),
        client_ip: row.get(6),
        ip_region: row.get(7),
        admin_note: row.get(8),
        failure_reason: row.get(9),
        issued_key_id: row.get(10),
        issued_key_name: row.get(11),
        created_at: row.get(12),
        updated_at: row.get(13),
        processed_at: row.get(14),
    }
}


pub fn decode_admin_sponsor_request_row(row: PgRow) -> AdminSponsorRequest {
    AdminSponsorRequest {
        request_id: row.get(0),
        requester_email: row.get(1),
        sponsor_message: row.get(2),
        display_name: row.get(3),
        github_id: row.get(4),
        frontend_page_url: row.get(5),
        status: row.get(6),
        client_ip: row.get(7),
        ip_region: row.get(8),
        admin_note: row.get(9),
        failure_reason: row.get(10),
        payment_email_sent_at: row.get(11),
        created_at: row.get(12),
        updated_at: row.get(13),
        processed_at: row.get(14),
    }
}
