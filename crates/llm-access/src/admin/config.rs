//! Runtime configuration administration and validation.

use super::*;

pub(super) static RUNTIME_CONFIG_UPDATE_LOCK: tokio::sync::Mutex<()> =
    tokio::sync::Mutex::const_new(());

/// Secrets are exposed only by the access-checked admin configuration
/// endpoints, not by the shared runtime config's general-purpose serialization.
#[derive(serde::Serialize)]
struct RuntimeConfigResponse {
    #[serde(flatten)]
    config: AdminRuntimeConfig,
    moderation_fallback_api_key: String,
    moderation_fallback_additional_targets: Vec<llm_access_core::store::ModerationFallbackTarget>,
}

fn runtime_config_response(mut config: AdminRuntimeConfig) -> Response {
    // Return the same resolved defaults used by dispatch, including new fields
    // absent from persisted JSON, so operators can edit or disable them.
    config.kiro_cache_policy_json =
        match parse_kiro_cache_policy_json(&config.kiro_cache_policy_json)
            .and_then(|policy| Ok(serde_json::to_string(&policy)?))
        {
            Ok(policy) => policy,
            Err(_) => return internal_error("Invalid Kiro cache policy").into_response(),
        };
    let moderation_fallback_api_key = config.moderation_fallback_api_key.clone();
    let moderation_fallback_additional_targets =
        config.moderation_fallback_additional_targets.clone();
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(RuntimeConfigResponse {
            config,
            moderation_fallback_api_key,
            moderation_fallback_additional_targets,
        }),
    )
        .into_response()
}

#[cfg(test)]
mod credit_floor_tests {
    use super::*;

    #[tokio::test]
    async fn config_read_exposes_floor_defaults_and_update_persists_disable() {
        let current = AdminRuntimeConfig::default();
        let response = runtime_config_response(current.clone());
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let json: serde_json::Value = serde_json::from_slice(&bytes).expect("response JSON");
        let mut policy: serde_json::Value = serde_json::from_str(
            json["kiro_cache_policy_json"]
                .as_str()
                .expect("policy string"),
        )
        .expect("policy JSON");
        assert_eq!(policy["credit_input_floor"]["enabled"], true);
        assert_eq!(policy["credit_input_floor"]["max_input_growth_multiplier"], 3.0);
        assert_eq!(policy["credit_input_floor"]["small_request_burst"]["request_threshold"], 5);
        assert_eq!(policy["credit_input_floor"]["small_request_burst"]["max_input_tokens"], 3000);
        assert_eq!(
            policy["credit_input_floor"]["model_curves"]
                .as_array()
                .expect("curves")
                .len(),
            7
        );
        policy["credit_input_floor"]["enabled"] = serde_json::json!(false);
        policy["credit_input_floor"]["max_input_growth_multiplier"] = serde_json::json!(2.5);
        policy["credit_input_floor"]["small_request_burst"]["request_threshold"] =
            serde_json::json!(4);
        let updated = apply_runtime_config_update(current, UpdateAdminRuntimeConfig {
            kiro_cache_policy_json: Some(policy.to_string()),
            ..Default::default()
        })
        .expect("valid update");
        let parsed =
            parse_kiro_cache_policy_json(&updated.kiro_cache_policy_json).expect("resolved policy");
        assert!(!parsed.credit_input_floor.enabled);
        assert_eq!(parsed.credit_input_floor.max_input_growth_multiplier, 2.5);
        assert_eq!(
            parsed
                .credit_input_floor
                .small_request_burst
                .request_threshold,
            4
        );
    }
}


pub(crate) async fn get_llm_gateway_config(
    State(state): State<HttpState>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match state.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => {
            kiro_refresh::configure_refresh_concurrency(
                config.kiro_auth_refresh_max_concurrency,
                config.kiro_auth_refresh_per_proxy_max_concurrency,
            );
            runtime_config_response(config)
        },
        Err(_) => internal_error("Failed to load llm gateway config").into_response(),
    }
}

pub(crate) async fn post_llm_gateway_config(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Json(request): Json<UpdateAdminRuntimeConfig>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let _guard = RUNTIME_CONFIG_UPDATE_LOCK.lock().await;
    let current = match state.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => config,
        Err(_) => return internal_error("Failed to load llm gateway config").into_response(),
    };
    let config = match apply_runtime_config_update(current, request) {
        Ok(config) => config,
        Err(response) => return response.into_response(),
    };
    match state
        .admin_config_store
        .update_admin_runtime_config(config)
        .await
    {
        Ok(config) => {
            kiro_refresh::configure_refresh_concurrency(
                config.kiro_auth_refresh_max_concurrency,
                config.kiro_auth_refresh_per_proxy_max_concurrency,
            );
            runtime_config_response(config)
        },
        Err(_) => internal_error("Failed to update llm gateway config").into_response(),
    }
}

pub(crate) fn apply_runtime_config_update(
    current: AdminRuntimeConfig,
    request: UpdateAdminRuntimeConfig,
) -> Result<AdminRuntimeConfig, AdminHttpError> {
    let fallback_services = match request.fallback_services {
        Some(services) => {
            core_store::normalize_fallback_services(services, &current.fallback_services)
                .map_err(bad_request)?
        },
        None => current.fallback_services,
    };
    let auth_cache_ttl_seconds = request
        .auth_cache_ttl_seconds
        .unwrap_or(current.auth_cache_ttl_seconds);
    validate_range(
        "auth_cache_ttl_seconds",
        auth_cache_ttl_seconds,
        MIN_RUNTIME_CACHE_TTL_SECONDS,
        MAX_RUNTIME_CACHE_TTL_SECONDS,
    )?;

    let global_request_rpm_limit = request
        .global_request_rpm_limit
        .unwrap_or(current.global_request_rpm_limit);
    validate_range("global_request_rpm_limit", global_request_rpm_limit, 1, 1_000_000)?;

    let max_request_body_bytes = request
        .max_request_body_bytes
        .unwrap_or(current.max_request_body_bytes);
    validate_range(
        "max_request_body_bytes",
        max_request_body_bytes,
        MIN_RUNTIME_REQUEST_BODY_BYTES,
        MAX_RUNTIME_REQUEST_BODY_BYTES,
    )?;

    let account_failure_retry_limit = request
        .account_failure_retry_limit
        .unwrap_or(current.account_failure_retry_limit);
    validate_range(
        "account_failure_retry_limit",
        account_failure_retry_limit,
        MIN_RUNTIME_ACCOUNT_FAILURE_RETRY_LIMIT,
        MAX_RUNTIME_ACCOUNT_FAILURE_RETRY_LIMIT,
    )?;

    let codex_client_version = match request.codex_client_version.as_deref() {
        Some(value) => normalize_codex_client_version(value)
            .ok_or_else(|| bad_request("codex_client_version is invalid"))?,
        None => current.codex_client_version,
    };
    let codex_upstream_error_cooldown_seconds = request
        .codex_upstream_error_cooldown_seconds
        .unwrap_or(current.codex_upstream_error_cooldown_seconds);
    validate_range(
        "codex_upstream_error_cooldown_seconds",
        codex_upstream_error_cooldown_seconds,
        MIN_RUNTIME_CODEX_UPSTREAM_ERROR_COOLDOWN_SECONDS,
        MAX_RUNTIME_CODEX_UPSTREAM_ERROR_COOLDOWN_SECONDS,
    )?;

    let codex_status_refresh_min_interval_seconds = request
        .codex_status_refresh_min_interval_seconds
        .unwrap_or(current.codex_status_refresh_min_interval_seconds);
    let codex_status_refresh_max_interval_seconds = request
        .codex_status_refresh_max_interval_seconds
        .unwrap_or(current.codex_status_refresh_max_interval_seconds);
    validate_runtime_refresh_window(
        codex_status_refresh_min_interval_seconds,
        codex_status_refresh_max_interval_seconds,
    )?;
    let codex_status_account_jitter_max_seconds = request
        .codex_status_account_jitter_max_seconds
        .unwrap_or(current.codex_status_account_jitter_max_seconds);
    validate_max(
        "codex_status_account_jitter_max_seconds",
        codex_status_account_jitter_max_seconds,
        MAX_RUNTIME_STATUS_ACCOUNT_JITTER_SECONDS,
    )?;
    let codex_weight_free = request
        .codex_weight_free
        .unwrap_or(current.codex_weight_free);
    let codex_weight_plus = request
        .codex_weight_plus
        .unwrap_or(current.codex_weight_plus);
    let codex_weight_pro5x = request
        .codex_weight_pro5x
        .unwrap_or(current.codex_weight_pro5x);
    let codex_weight_pro20x = request
        .codex_weight_pro20x
        .unwrap_or(current.codex_weight_pro20x);
    validate_max("codex_weight_free", codex_weight_free, u64::MAX)?;
    validate_max("codex_weight_plus", codex_weight_plus, u64::MAX)?;
    validate_max("codex_weight_pro5x", codex_weight_pro5x, u64::MAX)?;
    validate_max("codex_weight_pro20x", codex_weight_pro20x, u64::MAX)?;
    let codex_usage_pre_subtraction_enabled = request
        .codex_usage_pre_subtraction_enabled
        .unwrap_or(current.codex_usage_pre_subtraction_enabled);
    let codex_usage_pre_subtraction_tokens = request
        .codex_usage_pre_subtraction_tokens
        .unwrap_or(current.codex_usage_pre_subtraction_tokens);
    validate_max(
        "codex_usage_pre_subtraction_tokens",
        codex_usage_pre_subtraction_tokens,
        1_000_000,
    )?;

    let codex_session_affinity_enabled = request
        .codex_session_affinity_enabled
        .unwrap_or(current.codex_session_affinity_enabled);
    let codex_session_affinity_max_entries = request
        .codex_session_affinity_max_entries
        .unwrap_or(current.codex_session_affinity_max_entries);
    validate_max(
        "codex_session_affinity_max_entries",
        codex_session_affinity_max_entries,
        MAX_RUNTIME_CODEX_AFFINITY_MAX_ENTRIES,
    )?;
    let codex_session_affinity_ttl_seconds = request
        .codex_session_affinity_ttl_seconds
        .unwrap_or(current.codex_session_affinity_ttl_seconds);
    validate_max(
        "codex_session_affinity_ttl_seconds",
        codex_session_affinity_ttl_seconds,
        MAX_RUNTIME_CODEX_AFFINITY_TTL_SECONDS,
    )?;
    let codex_fallback_affinity_enabled = request
        .codex_fallback_affinity_enabled
        .unwrap_or(current.codex_fallback_affinity_enabled);
    let codex_fallback_affinity_ttl_seconds = request
        .codex_fallback_affinity_ttl_seconds
        .unwrap_or(current.codex_fallback_affinity_ttl_seconds);
    validate_max(
        "codex_fallback_affinity_ttl_seconds",
        codex_fallback_affinity_ttl_seconds,
        MAX_RUNTIME_CODEX_AFFINITY_TTL_SECONDS,
    )?;
    let codex_fallback_affinity_prefix_bytes = request
        .codex_fallback_affinity_prefix_bytes
        .unwrap_or(current.codex_fallback_affinity_prefix_bytes);
    validate_max(
        "codex_fallback_affinity_prefix_bytes",
        codex_fallback_affinity_prefix_bytes,
        MAX_RUNTIME_CODEX_FALLBACK_PREFIX_BYTES,
    )?;
    let codex_fallback_affinity_min_body_bytes = request
        .codex_fallback_affinity_min_body_bytes
        .unwrap_or(current.codex_fallback_affinity_min_body_bytes);
    validate_max(
        "codex_fallback_affinity_min_body_bytes",
        codex_fallback_affinity_min_body_bytes,
        MAX_RUNTIME_CODEX_FALLBACK_PREFIX_BYTES,
    )?;

    let kiro_status_refresh_min_interval_seconds = request
        .kiro_status_refresh_min_interval_seconds
        .unwrap_or(current.kiro_status_refresh_min_interval_seconds);
    let kiro_status_refresh_max_interval_seconds = request
        .kiro_status_refresh_max_interval_seconds
        .unwrap_or(current.kiro_status_refresh_max_interval_seconds);
    validate_runtime_refresh_window(
        kiro_status_refresh_min_interval_seconds,
        kiro_status_refresh_max_interval_seconds,
    )?;
    let kiro_status_account_jitter_max_seconds = request
        .kiro_status_account_jitter_max_seconds
        .unwrap_or(current.kiro_status_account_jitter_max_seconds);
    validate_max(
        "kiro_status_account_jitter_max_seconds",
        kiro_status_account_jitter_max_seconds,
        MAX_RUNTIME_STATUS_ACCOUNT_JITTER_SECONDS,
    )?;
    let kiro_auth_refresh_max_concurrency = request
        .kiro_auth_refresh_max_concurrency
        .unwrap_or(current.kiro_auth_refresh_max_concurrency);
    validate_range(
        "kiro_auth_refresh_max_concurrency",
        kiro_auth_refresh_max_concurrency,
        1,
        MAX_RUNTIME_KIRO_AUTH_REFRESH_CONCURRENCY,
    )?;
    let kiro_auth_refresh_per_proxy_max_concurrency = request
        .kiro_auth_refresh_per_proxy_max_concurrency
        .unwrap_or(current.kiro_auth_refresh_per_proxy_max_concurrency);
    validate_range(
        "kiro_auth_refresh_per_proxy_max_concurrency",
        kiro_auth_refresh_per_proxy_max_concurrency,
        1,
        MAX_RUNTIME_KIRO_AUTH_REFRESH_CONCURRENCY,
    )?;
    let dispatch_cache_max_bytes = request
        .dispatch_cache_max_bytes
        .unwrap_or(current.dispatch_cache_max_bytes);
    validate_range(
        "dispatch_cache_max_bytes",
        dispatch_cache_max_bytes,
        llm_access_core::store::MIN_DISPATCH_CACHE_MAX_BYTES,
        llm_access_core::store::MAX_DISPATCH_CACHE_MAX_BYTES,
    )?;
    let kiro_upstream_headers_timeout_ms = request
        .kiro_upstream_headers_timeout_ms
        .unwrap_or(current.kiro_upstream_headers_timeout_ms);
    validate_range(
        "kiro_upstream_headers_timeout_ms",
        kiro_upstream_headers_timeout_ms,
        MIN_RUNTIME_KIRO_UPSTREAM_HEADERS_TIMEOUT_MS,
        MAX_RUNTIME_KIRO_UPSTREAM_HEADERS_TIMEOUT_MS,
    )?;
    let kiro_rate_limit_cooldown_seconds = request
        .kiro_rate_limit_cooldown_seconds
        .unwrap_or(current.kiro_rate_limit_cooldown_seconds);
    validate_range("kiro_rate_limit_cooldown_seconds", kiro_rate_limit_cooldown_seconds, 1, 900)?;
    let kiro_stream_idle_timeout_ms = request
        .kiro_stream_idle_timeout_ms
        .unwrap_or(current.kiro_stream_idle_timeout_ms);
    validate_range(
        "kiro_stream_idle_timeout_ms",
        kiro_stream_idle_timeout_ms,
        MIN_RUNTIME_KIRO_STREAM_IDLE_TIMEOUT_MS,
        MAX_RUNTIME_KIRO_STREAM_IDLE_TIMEOUT_MS,
    )?;

    let usage_event_flush_batch_size = request
        .usage_event_flush_batch_size
        .unwrap_or(current.usage_event_flush_batch_size);
    validate_range(
        "usage_event_flush_batch_size",
        usage_event_flush_batch_size,
        MIN_RUNTIME_USAGE_EVENT_FLUSH_BATCH_SIZE,
        MAX_RUNTIME_USAGE_EVENT_FLUSH_BATCH_SIZE,
    )?;
    let usage_event_flush_interval_seconds = request
        .usage_event_flush_interval_seconds
        .unwrap_or(current.usage_event_flush_interval_seconds);
    validate_range(
        "usage_event_flush_interval_seconds",
        usage_event_flush_interval_seconds,
        MIN_RUNTIME_USAGE_EVENT_FLUSH_INTERVAL_SECONDS,
        MAX_RUNTIME_USAGE_EVENT_FLUSH_INTERVAL_SECONDS,
    )?;
    let usage_event_flush_max_buffer_bytes = request
        .usage_event_flush_max_buffer_bytes
        .unwrap_or(current.usage_event_flush_max_buffer_bytes);
    validate_range(
        "usage_event_flush_max_buffer_bytes",
        usage_event_flush_max_buffer_bytes,
        MIN_RUNTIME_USAGE_EVENT_FLUSH_MAX_BUFFER_BYTES,
        MAX_RUNTIME_USAGE_EVENT_FLUSH_MAX_BUFFER_BYTES,
    )?;
    let duckdb_usage_memory_limit_mib = request
        .duckdb_usage_memory_limit_mib
        .unwrap_or(current.duckdb_usage_memory_limit_mib);
    validate_range(
        "duckdb_usage_memory_limit_mib",
        duckdb_usage_memory_limit_mib,
        MIN_RUNTIME_DUCKDB_USAGE_MEMORY_LIMIT_MIB,
        MAX_RUNTIME_DUCKDB_USAGE_MEMORY_LIMIT_MIB,
    )?;
    let duckdb_usage_checkpoint_threshold_mib = request
        .duckdb_usage_checkpoint_threshold_mib
        .unwrap_or(current.duckdb_usage_checkpoint_threshold_mib);
    validate_range(
        "duckdb_usage_checkpoint_threshold_mib",
        duckdb_usage_checkpoint_threshold_mib,
        MIN_RUNTIME_DUCKDB_USAGE_CHECKPOINT_THRESHOLD_MIB,
        MAX_RUNTIME_DUCKDB_USAGE_CHECKPOINT_THRESHOLD_MIB,
    )?;
    let usage_analytics_retention_days = request
        .usage_analytics_retention_days
        .unwrap_or(current.usage_analytics_retention_days);
    validate_range(
        "usage_analytics_retention_days",
        usage_analytics_retention_days,
        MIN_RUNTIME_USAGE_ANALYTICS_RETENTION_DAYS,
        MAX_RUNTIME_USAGE_ANALYTICS_RETENTION_DAYS,
    )?;

    let usage_journal_enabled = request
        .usage_journal_enabled
        .unwrap_or(current.usage_journal_enabled);
    let usage_journal_max_file_bytes = request
        .usage_journal_max_file_bytes
        .unwrap_or(current.usage_journal_max_file_bytes);
    validate_range(
        "usage_journal_max_file_bytes",
        usage_journal_max_file_bytes,
        MIN_RUNTIME_USAGE_JOURNAL_FILE_BYTES,
        MAX_RUNTIME_USAGE_JOURNAL_FILE_BYTES,
    )?;
    let usage_journal_max_file_age_ms = request
        .usage_journal_max_file_age_ms
        .unwrap_or(current.usage_journal_max_file_age_ms);
    validate_range(
        "usage_journal_max_file_age_ms",
        usage_journal_max_file_age_ms,
        MIN_RUNTIME_USAGE_JOURNAL_FILE_AGE_MS,
        MAX_RUNTIME_USAGE_JOURNAL_FILE_AGE_MS,
    )?;
    let usage_journal_max_files = request
        .usage_journal_max_files
        .unwrap_or(current.usage_journal_max_files);
    validate_range(
        "usage_journal_max_files",
        usage_journal_max_files,
        1,
        MAX_RUNTIME_USAGE_JOURNAL_FILES,
    )?;
    let usage_journal_block_target_uncompressed_bytes = request
        .usage_journal_block_target_uncompressed_bytes
        .unwrap_or(current.usage_journal_block_target_uncompressed_bytes);
    validate_range(
        "usage_journal_block_target_uncompressed_bytes",
        usage_journal_block_target_uncompressed_bytes,
        MIN_RUNTIME_USAGE_JOURNAL_BLOCK_BYTES,
        MAX_RUNTIME_USAGE_JOURNAL_BLOCK_BYTES,
    )?;
    let usage_journal_block_max_events = request
        .usage_journal_block_max_events
        .unwrap_or(current.usage_journal_block_max_events);
    validate_range(
        "usage_journal_block_max_events",
        usage_journal_block_max_events,
        1,
        MAX_RUNTIME_USAGE_JOURNAL_BLOCK_EVENTS,
    )?;
    let usage_journal_fsync_interval_ms = request
        .usage_journal_fsync_interval_ms
        .unwrap_or(current.usage_journal_fsync_interval_ms);
    validate_max(
        "usage_journal_fsync_interval_ms",
        usage_journal_fsync_interval_ms,
        MAX_RUNTIME_USAGE_JOURNAL_FSYNC_INTERVAL_MS,
    )?;
    let usage_journal_zstd_level = request
        .usage_journal_zstd_level
        .unwrap_or(current.usage_journal_zstd_level);
    validate_i64_range(
        "usage_journal_zstd_level",
        usage_journal_zstd_level,
        0,
        MAX_RUNTIME_USAGE_JOURNAL_ZSTD_LEVEL,
    )?;
    let usage_journal_consumer_lease_ms = request
        .usage_journal_consumer_lease_ms
        .unwrap_or(current.usage_journal_consumer_lease_ms);
    validate_range(
        "usage_journal_consumer_lease_ms",
        usage_journal_consumer_lease_ms,
        MIN_RUNTIME_USAGE_JOURNAL_CONSUMER_LEASE_MS,
        MAX_RUNTIME_USAGE_JOURNAL_CONSUMER_LEASE_MS,
    )?;
    let usage_journal_delete_bad_files = request
        .usage_journal_delete_bad_files
        .unwrap_or(current.usage_journal_delete_bad_files);
    let usage_query_bind_addr = match request.usage_query_bind_addr.as_deref() {
        Some(value) => normalize_usage_query_bind_addr(value)?,
        None => current.usage_query_bind_addr,
    };
    let usage_query_base_url = match request.usage_query_base_url.as_deref() {
        Some(value) => normalize_usage_query_base_url(value)?,
        None => current.usage_query_base_url,
    };

    let kiro_cache_kmodels_json = request
        .kiro_cache_kmodels_json
        .unwrap_or(current.kiro_cache_kmodels_json);
    parse_kiro_cache_kmodels_json(&kiro_cache_kmodels_json)
        .map_err(|_| bad_request("kiro_cache_kmodels_json is invalid"))?;

    let kiro_billable_model_multipliers_json = match request.kiro_billable_model_multipliers_json {
        Some(value) => {
            let multipliers = parse_kiro_billable_model_multipliers_json(&value)
                .map_err(|_| bad_request("kiro_billable_model_multipliers_json is invalid"))?;
            serde_json::to_string(&multipliers).map_err(|_| {
                internal_error("Failed to normalize kiro billable multiplier config")
            })?
        },
        None => current.kiro_billable_model_multipliers_json,
    };

    let kiro_cache_policy_json = request
        .kiro_cache_policy_json
        .unwrap_or(current.kiro_cache_policy_json);
    let kiro_cache_policy_json = parse_kiro_cache_policy_json(&kiro_cache_policy_json)
        .and_then(|policy| Ok(serde_json::to_string(&policy)?))
        .map_err(|_| bad_request("kiro_cache_policy_json is invalid"))?;

    let kiro_context_usage_min_request_tokens = request
        .kiro_context_usage_min_request_tokens
        .unwrap_or(current.kiro_context_usage_min_request_tokens);
    validate_range(
        "kiro_context_usage_min_request_tokens",
        kiro_context_usage_min_request_tokens,
        1,
        MAX_RUNTIME_KIRO_CONTEXT_USAGE_MIN_REQUEST_TOKENS,
    )?;

    // `0` disables the proactive compaction gate, so allow it (validate_max,
    // not validate_positive).
    let kiro_compact_trigger_tokens = request
        .kiro_compact_trigger_tokens
        .unwrap_or(current.kiro_compact_trigger_tokens);
    validate_max(
        "kiro_compact_trigger_tokens",
        kiro_compact_trigger_tokens,
        MAX_RUNTIME_KIRO_COMPACT_TRIGGER_TOKENS,
    )?;

    let kiro_prefix_cache_mode = request
        .kiro_prefix_cache_mode
        .unwrap_or(current.kiro_prefix_cache_mode);
    validate_kiro_prefix_cache_mode(&kiro_prefix_cache_mode)?;

    let kiro_prefix_cache_max_tokens = request
        .kiro_prefix_cache_max_tokens
        .unwrap_or(current.kiro_prefix_cache_max_tokens);
    validate_positive("kiro_prefix_cache_max_tokens", kiro_prefix_cache_max_tokens)?;
    let kiro_prefix_cache_entry_ttl_seconds = request
        .kiro_prefix_cache_entry_ttl_seconds
        .unwrap_or(current.kiro_prefix_cache_entry_ttl_seconds);
    validate_positive("kiro_prefix_cache_entry_ttl_seconds", kiro_prefix_cache_entry_ttl_seconds)?;
    let kiro_conversation_anchor_max_entries = request
        .kiro_conversation_anchor_max_entries
        .unwrap_or(current.kiro_conversation_anchor_max_entries);
    validate_positive(
        "kiro_conversation_anchor_max_entries",
        kiro_conversation_anchor_max_entries,
    )?;
    let kiro_conversation_anchor_ttl_seconds = request
        .kiro_conversation_anchor_ttl_seconds
        .unwrap_or(current.kiro_conversation_anchor_ttl_seconds);
    validate_positive(
        "kiro_conversation_anchor_ttl_seconds",
        kiro_conversation_anchor_ttl_seconds,
    )?;
    let kiro_cache_snapshot_enabled = request
        .kiro_cache_snapshot_enabled
        .unwrap_or(current.kiro_cache_snapshot_enabled);
    let kiro_cache_snapshot_interval_seconds = request
        .kiro_cache_snapshot_interval_seconds
        .unwrap_or(current.kiro_cache_snapshot_interval_seconds);
    validate_range(
        "kiro_cache_snapshot_interval_seconds",
        kiro_cache_snapshot_interval_seconds,
        1,
        MAX_RUNTIME_KIRO_CACHE_SNAPSHOT_INTERVAL_SECONDS,
    )?;
    let kiro_cache_snapshot_ttl_seconds = request
        .kiro_cache_snapshot_ttl_seconds
        .unwrap_or(current.kiro_cache_snapshot_ttl_seconds);
    validate_range(
        "kiro_cache_snapshot_ttl_seconds",
        kiro_cache_snapshot_ttl_seconds,
        1,
        MAX_RUNTIME_KIRO_CACHE_SNAPSHOT_TTL_SECONDS,
    )?;
    let kiro_cache_snapshot_max_tokens = request
        .kiro_cache_snapshot_max_tokens
        .unwrap_or(current.kiro_cache_snapshot_max_tokens);
    validate_max(
        "kiro_cache_snapshot_max_tokens",
        kiro_cache_snapshot_max_tokens,
        MAX_RUNTIME_KIRO_CACHE_SNAPSHOT_CAP,
    )?;
    let kiro_cache_snapshot_max_anchor_entries = request
        .kiro_cache_snapshot_max_anchor_entries
        .unwrap_or(current.kiro_cache_snapshot_max_anchor_entries);
    validate_max(
        "kiro_cache_snapshot_max_anchor_entries",
        kiro_cache_snapshot_max_anchor_entries,
        MAX_RUNTIME_KIRO_CACHE_SNAPSHOT_CAP,
    )?;
    let kiro_thinking_guard_codex_key_id = request
        .kiro_thinking_guard_codex_key_id
        .as_deref()
        .map(normalize_optional_string)
        .unwrap_or(current.kiro_thinking_guard_codex_key_id);
    let moderation_fallback_base_url = match request.moderation_fallback_base_url {
        Some(value) => normalize_moderation_fallback_base_url(&value)?,
        None => current.moderation_fallback_base_url,
    };
    let moderation_fallback_api_key = request
        .moderation_fallback_api_key
        .map(|value| value.trim().to_string())
        .unwrap_or(current.moderation_fallback_api_key);
    if moderation_fallback_api_key.len() > 4_096 {
        return Err(bad_request("moderation_fallback_api_key must not exceed 4096 bytes"));
    }
    let moderation_fallback_model = request
        .moderation_fallback_model
        .unwrap_or(current.moderation_fallback_model)
        .trim()
        .to_string();
    if moderation_fallback_model.is_empty() || moderation_fallback_model.len() > 128 {
        return Err(bad_request("moderation_fallback_model must contain 1 to 128 bytes"));
    }
    let mut moderation_fallback_additional_targets = request
        .moderation_fallback_additional_targets
        .unwrap_or(current.moderation_fallback_additional_targets);
    if moderation_fallback_additional_targets.len() > 8 {
        return Err(bad_request("moderation fallback supports at most 8 additional targets"));
    }
    for target in &mut moderation_fallback_additional_targets {
        target.provider_type = target.provider_type.trim().to_string();
        if !matches!(target.provider_type.as_str(), "cursor" | "antigravity") {
            return Err(bad_request("fallback target provider_type must be cursor or antigravity"));
        }
        target.base_url = normalize_moderation_fallback_base_url(&target.base_url)?;
        target.model = target.model.trim().to_string();
        if target.model.is_empty() || target.model.len() > 128 {
            return Err(bad_request("fallback target model must contain 1 to 128 bytes"));
        }
        target.api_key = target.api_key.trim().to_string();
        if target.api_key.is_empty() || target.api_key.len() > 4096 {
            return Err(bad_request("fallback target API key must contain 1 to 4096 bytes"));
        }
    }
    let kiro_thinking_guard_keywords = request
        .kiro_thinking_guard_keywords
        .unwrap_or(current.kiro_thinking_guard_keywords);
    validate_kiro_thinking_guard_keywords(&kiro_thinking_guard_keywords)?;
    let kiro_thinking_guard_timeout_ms = request
        .kiro_thinking_guard_timeout_ms
        .unwrap_or(current.kiro_thinking_guard_timeout_ms);
    validate_range(
        "kiro_thinking_guard_timeout_ms",
        kiro_thinking_guard_timeout_ms,
        1_000,
        120_000,
    )?;
    let kiro_thinking_guard_identity_response_zh = normalize_guard_template(
        "kiro_thinking_guard_identity_response_zh",
        request
            .kiro_thinking_guard_identity_response_zh
            .unwrap_or(current.kiro_thinking_guard_identity_response_zh),
        true,
    )?;
    let kiro_thinking_guard_identity_response_en = normalize_guard_template(
        "kiro_thinking_guard_identity_response_en",
        request
            .kiro_thinking_guard_identity_response_en
            .unwrap_or(current.kiro_thinking_guard_identity_response_en),
        true,
    )?;
    let kiro_thinking_guard_refusal_response_zh = normalize_guard_template(
        "kiro_thinking_guard_refusal_response_zh",
        request
            .kiro_thinking_guard_refusal_response_zh
            .unwrap_or(current.kiro_thinking_guard_refusal_response_zh),
        false,
    )?;
    let kiro_thinking_guard_refusal_response_en = normalize_guard_template(
        "kiro_thinking_guard_refusal_response_en",
        request
            .kiro_thinking_guard_refusal_response_en
            .unwrap_or(current.kiro_thinking_guard_refusal_response_en),
        false,
    )?;

    Ok(AdminRuntimeConfig {
        fallback_services,
        global_request_rpm_limit,
        auth_cache_ttl_seconds,
        max_request_body_bytes,
        account_failure_retry_limit,
        codex_client_version,
        codex_upstream_error_cooldown_seconds,
        codex_status_refresh_min_interval_seconds,
        codex_status_refresh_max_interval_seconds,
        codex_status_account_jitter_max_seconds,
        codex_weight_free,
        codex_weight_plus,
        codex_weight_pro5x,
        codex_weight_pro20x,
        codex_usage_pre_subtraction_enabled,
        codex_usage_pre_subtraction_tokens,
        codex_session_affinity_enabled,
        codex_session_affinity_max_entries,
        codex_session_affinity_ttl_seconds,
        codex_fallback_affinity_enabled,
        codex_fallback_affinity_ttl_seconds,
        codex_fallback_affinity_prefix_bytes,
        codex_fallback_affinity_min_body_bytes,
        kiro_status_refresh_min_interval_seconds,
        kiro_status_refresh_max_interval_seconds,
        kiro_status_account_jitter_max_seconds,
        kiro_auth_refresh_max_concurrency,
        kiro_auth_refresh_per_proxy_max_concurrency,
        dispatch_cache_max_bytes,
        kiro_upstream_headers_timeout_ms,
        kiro_stream_idle_timeout_ms,
        kiro_rate_limit_cooldown_seconds,
        usage_event_flush_batch_size,
        usage_event_flush_interval_seconds,
        usage_event_flush_max_buffer_bytes,
        duckdb_usage_memory_limit_mib,
        duckdb_usage_checkpoint_threshold_mib,
        usage_analytics_retention_days,
        usage_journal_enabled,
        usage_journal_max_file_bytes,
        usage_journal_max_file_age_ms,
        usage_journal_max_files,
        usage_journal_block_target_uncompressed_bytes,
        usage_journal_block_max_events,
        usage_journal_fsync_interval_ms,
        usage_journal_zstd_level,
        usage_journal_consumer_lease_ms,
        usage_journal_delete_bad_files,
        usage_query_bind_addr,
        usage_query_base_url,
        kiro_cache_kmodels_json,
        kiro_billable_model_multipliers_json,
        kiro_cache_policy_json,
        kiro_context_usage_min_request_tokens,
        kiro_compact_trigger_tokens,
        kiro_prefix_cache_mode,
        kiro_prefix_cache_max_tokens,
        kiro_prefix_cache_entry_ttl_seconds,
        kiro_conversation_anchor_max_entries,
        kiro_conversation_anchor_ttl_seconds,
        kiro_cache_snapshot_enabled,
        kiro_cache_snapshot_interval_seconds,
        kiro_cache_snapshot_ttl_seconds,
        kiro_cache_snapshot_max_tokens,
        kiro_cache_snapshot_max_anchor_entries,
        kiro_thinking_guard_codex_key_id,
        moderation_fallback_base_url,
        moderation_fallback_api_key_configured: !moderation_fallback_api_key.is_empty(),
        moderation_fallback_api_key,
        moderation_fallback_model,
        moderation_fallback_additional_targets,
        kiro_thinking_guard_keywords,
        kiro_thinking_guard_timeout_ms,
        kiro_thinking_guard_identity_response_zh,
        kiro_thinking_guard_identity_response_en,
        kiro_thinking_guard_refusal_response_zh,
        kiro_thinking_guard_refusal_response_en,
    })
}

fn normalize_moderation_fallback_base_url(raw: &str) -> Result<String, AdminHttpError> {
    let trimmed = raw.trim().trim_end_matches('/');
    let url = url::Url::parse(trimmed)
        .map_err(|_| bad_request("moderation_fallback_base_url must be a valid URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !matches!(url.path(), "" | "/")
    {
        return Err(bad_request(
            "moderation_fallback_base_url must be an HTTP(S) origin without credentials, path, \
             query, or fragment",
        ));
    }
    Ok(trimmed.to_string())
}


pub(crate) fn validate_range(
    field: &str,
    value: u64,
    min: u64,
    max: u64,
) -> Result<(), AdminHttpError> {
    if (min..=max).contains(&value) {
        Ok(())
    } else {
        Err(bad_request(&format!("{field} is out of range")))
    }
}

pub(crate) fn validate_i64_range(
    field: &str,
    value: i64,
    min: i64,
    max: i64,
) -> Result<(), AdminHttpError> {
    if (min..=max).contains(&value) {
        Ok(())
    } else {
        Err(bad_request(&format!("{field} is out of range")))
    }
}

pub(crate) fn validate_max(field: &str, value: u64, max: u64) -> Result<(), AdminHttpError> {
    if value <= max {
        Ok(())
    } else {
        Err(bad_request(&format!("{field} is out of range")))
    }
}

pub(crate) fn validate_positive(field: &str, value: u64) -> Result<(), AdminHttpError> {
    if value > 0 {
        Ok(())
    } else {
        Err(bad_request(&format!("{field} must be positive")))
    }
}

pub(crate) fn normalize_usage_query_bind_addr(value: &str) -> Result<String, AdminHttpError> {
    let trimmed = value.trim();
    if trimmed.parse::<SocketAddr>().is_ok() {
        Ok(trimmed.to_string())
    } else {
        Err(bad_request("usage_query_bind_addr is invalid"))
    }
}

pub(crate) fn normalize_usage_query_base_url(value: &str) -> Result<String, AdminHttpError> {
    let trimmed = value.trim().trim_end_matches('/');
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        Ok(trimmed.to_string())
    } else {
        Err(bad_request("usage_query_base_url is invalid"))
    }
}


#[cfg(test)]
mod runtime_response_tests {
    use super::*;

    fn additional_target() -> llm_access_core::store::ModerationFallbackTarget {
        llm_access_core::store::ModerationFallbackTarget {
            provider_type: "antigravity".into(),
            base_url: "http://127.0.0.1:19095".into(),
            model: "gemini-3.8-flash-tiered".into(),
            api_key: "additional-secret".into(),
        }
    }

    #[tokio::test]
    async fn admin_runtime_response_returns_current_secret_and_disables_caching() {
        for secret in ["runtime-test-secret", ""] {
            let config = AdminRuntimeConfig {
                moderation_fallback_api_key: secret.to_string(),
                moderation_fallback_api_key_configured: !secret.is_empty(),
                moderation_fallback_additional_targets: vec![additional_target()],
                ..Default::default()
            };
            // Ordinary serialization remains redacted outside this admin response.
            let ordinary = serde_json::to_value(&config).expect("serialize shared config");
            assert!(ordinary.get("moderation_fallback_api_key").is_none());
            assert!(!ordinary.to_string().contains("additional-secret"));
            let response = runtime_config_response(config);
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            let body = to_bytes(response.into_body(), 1024 * 1024)
                .await
                .expect("read admin response");
            let value: serde_json::Value =
                serde_json::from_slice(&body).expect("decode admin response");
            assert_eq!(value["moderation_fallback_api_key"], secret);
            assert_eq!(value["moderation_fallback_api_key_configured"], !secret.is_empty());
            assert_eq!(
                value["moderation_fallback_additional_targets"][0]["api_key"],
                "additional-secret"
            );
            assert!(value.get("codex_client_version").is_some());
            assert!(value.get("config").is_none());
        }
    }

    #[test]
    fn fallback_chain_is_validated_and_preserved_by_sparse_updates() {
        let targets = vec![additional_target(), llm_access_core::store::ModerationFallbackTarget {
            model: "claude-sonnet-4-6".into(),
            ..additional_target()
        }];
        let config =
            apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
                moderation_fallback_additional_targets: Some(targets.clone()),
                ..Default::default()
            })
            .expect("valid runtime fallback configuration");
        let config = apply_runtime_config_update(config, UpdateAdminRuntimeConfig {
            codex_client_version: Some("0.155.1".into()),
            ..Default::default()
        })
        .expect("valid runtime fallback configuration");
        assert_eq!(config.moderation_fallback_additional_targets, targets);
        for target in [
            llm_access_core::store::ModerationFallbackTarget {
                base_url: "http://host/v1".into(),
                ..additional_target()
            },
            llm_access_core::store::ModerationFallbackTarget {
                base_url: "http://user:pass@host".into(),
                ..additional_target()
            },
            llm_access_core::store::ModerationFallbackTarget {
                api_key: "".into(),
                ..additional_target()
            },
            llm_access_core::store::ModerationFallbackTarget {
                model: "".into(),
                ..additional_target()
            },
            llm_access_core::store::ModerationFallbackTarget {
                provider_type: "codex".into(),
                ..additional_target()
            },
        ] {
            assert!(apply_runtime_config_update(config.clone(), UpdateAdminRuntimeConfig {
                moderation_fallback_additional_targets: Some(vec![target]),
                ..Default::default()
            })
            .is_err());
        }
        let cleared = apply_runtime_config_update(config, UpdateAdminRuntimeConfig {
            moderation_fallback_additional_targets: Some(Vec::new()),
            ..Default::default()
        })
        .expect("valid runtime fallback configuration");
        assert!(cleared.moderation_fallback_additional_targets.is_empty());
    }

    #[test]
    fn runtime_secret_is_preserved_by_sparse_updates_and_can_be_explicitly_cleared() {
        let current = AdminRuntimeConfig {
            moderation_fallback_api_key: "runtime-test-secret".to_string(),
            moderation_fallback_api_key_configured: true,
            ..Default::default()
        };
        let updated = apply_runtime_config_update(current, UpdateAdminRuntimeConfig {
            codex_client_version: Some("0.153.0".to_string()),
            ..Default::default()
        })
        .expect("update client version without changing the secret");
        assert_eq!(updated.moderation_fallback_api_key, "runtime-test-secret");
        let cleared = apply_runtime_config_update(updated, UpdateAdminRuntimeConfig {
            moderation_fallback_api_key: Some(String::new()),
            ..Default::default()
        })
        .expect("explicitly clear the secret");
        assert!(cleared.moderation_fallback_api_key.is_empty());
        assert!(!cleared.moderation_fallback_api_key_configured);
    }

    #[test]
    fn runtime_admin_access_still_rejects_public_requests_without_admin_token() {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, "ackingliu.top".parse().expect("valid host"));
        headers.insert("x-forwarded-for", "8.8.8.8".parse().expect("valid public IP"));
        assert!(ensure_admin_access(&headers).is_err());
    }
}
