//! Runtime-config record load/store/cache + the `AdminConfigStore` impl.

use anyhow::Context;
use async_trait::async_trait;
use llm_access_core::store::{self as core_store, AdminConfigStore, AdminRuntimeConfig};

use super::{decode::decode_runtime_config_row, PostgresControlRepository};
use crate::records::RuntimeConfigRecord;

impl PostgresControlRepository {
    pub(super) async fn load_runtime_config_record(
        &self,
    ) -> anyhow::Result<Option<RuntimeConfigRecord>> {
        self.ensure_connection_alive()?;
        let row = self
            .client
            .query_opt(
                "SELECT
                    id,
                    auth_cache_ttl_seconds,
                    max_request_body_bytes,
                    account_failure_retry_limit,
                    codex_client_version,
                    kiro_channel_max_concurrency,
                    kiro_channel_min_start_interval_ms,
                    codex_status_refresh_min_interval_seconds,
                    codex_status_refresh_max_interval_seconds,
                    codex_status_account_jitter_max_seconds,
                    codex_weight_free,
                    codex_weight_plus,
                    codex_weight_pro5x,
                    codex_weight_pro20x,
                    kiro_status_refresh_min_interval_seconds,
                    kiro_status_refresh_max_interval_seconds,
                    kiro_status_account_jitter_max_seconds,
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
                    usage_event_maintenance_enabled,
                    usage_event_maintenance_interval_seconds,
                    usage_event_detail_retention_days,
                    kiro_cache_kmodels_json::text AS kiro_cache_kmodels_json,
                    kiro_billable_model_multipliers_json::text
                        AS kiro_billable_model_multipliers_json,
                    kiro_cache_policy_json::text AS kiro_cache_policy_json,
                    kiro_context_usage_min_request_tokens,
                    kiro_compact_trigger_tokens,
                    kiro_prefix_cache_mode,
                    kiro_prefix_cache_max_tokens,
                    kiro_prefix_cache_entry_ttl_seconds,
                    kiro_conversation_anchor_max_entries,
                    kiro_conversation_anchor_ttl_seconds,
                    kiro_thinking_guard_codex_key_id,
                    kiro_thinking_guard_keywords_json::text
                        AS kiro_thinking_guard_keywords_json,
                    codex_session_affinity_enabled,
                    codex_session_affinity_max_entries,
                    codex_session_affinity_ttl_seconds,
                    codex_fallback_affinity_enabled,
                    codex_fallback_affinity_ttl_seconds,
                    codex_fallback_affinity_prefix_bytes,
                    codex_fallback_affinity_min_body_bytes,
                    updated_at_ms,
                    kiro_cache_snapshot_enabled,
                    kiro_cache_snapshot_interval_seconds,
                    kiro_cache_snapshot_ttl_seconds,
                    kiro_cache_snapshot_max_tokens,
                    kiro_cache_snapshot_max_anchor_entries,
                    codex_upstream_error_cooldown_seconds,
                    kiro_thinking_guard_timeout_ms,
                    kiro_thinking_guard_identity_response_zh,
                    kiro_thinking_guard_identity_response_en,
                    kiro_thinking_guard_refusal_response_zh,
                    kiro_thinking_guard_refusal_response_en,
                    kiro_upstream_headers_timeout_ms,
                    kiro_stream_idle_timeout_ms,
                    kiro_auth_refresh_max_concurrency,
                    kiro_auth_refresh_per_proxy_max_concurrency,
                    dispatch_cache_max_bytes,
                    codex_usage_pre_subtraction_enabled,
                    codex_usage_pre_subtraction_tokens,
                    moderation_fallback_base_url,
                    moderation_fallback_api_key,
                    moderation_fallback_model,
                    global_request_rpm_limit,
                    moderation_fallback_additional_targets_json,
                    codex_turn_state_json, proxy_groups_json, fallback_services_json
                 FROM llm_runtime_config
                 WHERE id = 'default'",
                &[],
            )
            .await
            .context("load runtime config")?;
        row.map(decode_runtime_config_row).transpose()
    }

    pub(super) async fn load_runtime_config_record_cached(
        &self,
    ) -> anyhow::Result<Option<RuntimeConfigRecord>> {
        let Some(cache) = self.request_cache.as_ref() else {
            return self.load_runtime_config_record().await;
        };
        let cache_key = cache.runtime_config_key();
        match cache
            .get_json::<crate::request_cache::CachedRuntimeConfigLookup>(&cache_key)
            .await
        {
            Ok(Some(lookup)) => return Ok(lookup.record),
            Ok(None) => {},
            Err(err) => {
                tracing::warn!(
                    key = %cache_key,
                    error = ?err,
                    "request cache runtime-config read failed; falling back to postgres"
                );
            },
        }
        let record = self.load_runtime_config_record().await?;
        let lookup = crate::request_cache::CachedRuntimeConfigLookup {
            record: record.clone(),
        };
        if let Err(err) = cache
            .set_json(&cache_key, &lookup, cache.runtime_config_ttl())
            .await
        {
            tracing::warn!(
                key = %cache_key,
                error = ?err,
                "request cache runtime-config write failed"
            );
        }
        Ok(record)
    }

    async fn store_runtime_config_record_cached(&self, record: Option<&RuntimeConfigRecord>) {
        let Some(cache) = self.request_cache.as_ref() else {
            return;
        };
        let cache_key = cache.runtime_config_key();
        let lookup = crate::request_cache::CachedRuntimeConfigLookup {
            record: record.cloned(),
        };
        if let Err(err) = cache
            .set_json(&cache_key, &lookup, cache.runtime_config_ttl())
            .await
        {
            tracing::warn!(
                key = %cache_key,
                error = ?err,
                "request cache runtime-config write-through failed"
            );
        }
    }

    async fn upsert_runtime_config_record(
        &self,
        record: &RuntimeConfigRecord,
    ) -> anyhow::Result<()> {
        self.write_runtime_config_record(record, false).await?;
        Ok(())
    }

    /// Insert-only is used by background initialization so an operator's first
    /// concurrent config write can never be replaced by built-in defaults.
    async fn write_runtime_config_record(
        &self,
        record: &RuntimeConfigRecord,
        insert_only: bool,
    ) -> anyhow::Result<bool> {
        self.ensure_connection_alive()?;
        let fallback_targets_json =
            serde_json::to_string(&record.moderation_fallback_additional_targets)
                .context("encode moderation fallback targets")?;
        let turn_state_json = serde_json::to_string(&record.codex_turn_state)?;
        let proxy_groups_json = serde_json::to_string(&record.proxy_groups)?;
        let fallback_services_json = serde_json::to_string(
            &record
                .fallback_services
                .iter()
                .map(core_store::FallbackService::storage_value)
                .collect::<Vec<_>>(),
        )?;
        let changed = self
            .client
            .execute(
                "INSERT INTO llm_runtime_config (
                    id, auth_cache_ttl_seconds, max_request_body_bytes,
                    account_failure_retry_limit, codex_client_version,
                    kiro_channel_max_concurrency, kiro_channel_min_start_interval_ms,
                    codex_status_refresh_min_interval_seconds,
                    codex_status_refresh_max_interval_seconds,
                    codex_status_account_jitter_max_seconds,
                    codex_weight_free, codex_weight_plus, codex_weight_pro5x,
                    codex_weight_pro20x, kiro_status_refresh_min_interval_seconds,
                    kiro_status_refresh_max_interval_seconds,
                    kiro_status_account_jitter_max_seconds,
                    usage_event_flush_batch_size, usage_event_flush_interval_seconds,
                    usage_event_flush_max_buffer_bytes, duckdb_usage_memory_limit_mib,
                    duckdb_usage_checkpoint_threshold_mib, usage_analytics_retention_days,
                    usage_journal_enabled, usage_journal_max_file_bytes,
                    usage_journal_max_file_age_ms, usage_journal_max_files,
                    usage_journal_block_target_uncompressed_bytes,
                    usage_journal_block_max_events, usage_journal_fsync_interval_ms,
                    usage_journal_zstd_level, usage_journal_consumer_lease_ms,
                    usage_journal_delete_bad_files, usage_query_bind_addr,
                    usage_query_base_url, usage_event_maintenance_enabled,
                    usage_event_maintenance_interval_seconds,
                    usage_event_detail_retention_days, kiro_cache_kmodels_json,
                    kiro_billable_model_multipliers_json, kiro_cache_policy_json,
                    kiro_context_usage_min_request_tokens,
                    kiro_compact_trigger_tokens,
                    kiro_prefix_cache_mode, kiro_prefix_cache_max_tokens,
                    kiro_prefix_cache_entry_ttl_seconds,
                    kiro_conversation_anchor_max_entries,
                    kiro_conversation_anchor_ttl_seconds,
                    kiro_thinking_guard_codex_key_id,
                    kiro_thinking_guard_keywords_json,
                    codex_session_affinity_enabled,
                    codex_session_affinity_max_entries,
                    codex_session_affinity_ttl_seconds,
                    codex_fallback_affinity_enabled,
                    codex_fallback_affinity_ttl_seconds,
                    codex_fallback_affinity_prefix_bytes,
                    codex_fallback_affinity_min_body_bytes,
                    updated_at_ms,
                    kiro_cache_snapshot_enabled,
                    kiro_cache_snapshot_interval_seconds,
                    kiro_cache_snapshot_ttl_seconds,
                    kiro_cache_snapshot_max_tokens,
                    kiro_cache_snapshot_max_anchor_entries,
                    codex_upstream_error_cooldown_seconds,
                    kiro_thinking_guard_timeout_ms,
                    kiro_thinking_guard_identity_response_zh,
                    kiro_thinking_guard_identity_response_en,
                    kiro_thinking_guard_refusal_response_zh,
                    kiro_thinking_guard_refusal_response_en,
                    kiro_upstream_headers_timeout_ms,
                    kiro_stream_idle_timeout_ms,
                    kiro_auth_refresh_max_concurrency,
                    kiro_auth_refresh_per_proxy_max_concurrency,
                    dispatch_cache_max_bytes,
                    codex_usage_pre_subtraction_enabled,
                    codex_usage_pre_subtraction_tokens,
                    moderation_fallback_base_url,
                    moderation_fallback_api_key,
                    moderation_fallback_model,
                    global_request_rpm_limit,
                    moderation_fallback_additional_targets_json,
                    codex_turn_state_json, proxy_groups_json, fallback_services_json
                ) VALUES (
                    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
                    $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24,
                    $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35,
                    $36, $37, $38, $39::jsonb, $40::jsonb, $41::jsonb, $42,
                    $43, $44, $45, $46, $47, $48, $49, $50::jsonb, $51, $52,
                    $53, $54, $55, $56, $57, $58, $59, $60, $61, $62, $63,
                    $64, $65, $66, $67, $68, $69, $70, $71, $72, $73, $74, $75, $76,
                    $77, $78, $79, $80, $81, $82, $83, $84
                )
                ON CONFLICT(id) DO UPDATE SET
                    auth_cache_ttl_seconds = EXCLUDED.auth_cache_ttl_seconds,
                    max_request_body_bytes = EXCLUDED.max_request_body_bytes,
                    account_failure_retry_limit = EXCLUDED.account_failure_retry_limit,
                    codex_client_version = EXCLUDED.codex_client_version,
                    kiro_channel_max_concurrency = EXCLUDED.kiro_channel_max_concurrency,
                    kiro_channel_min_start_interval_ms =
                        EXCLUDED.kiro_channel_min_start_interval_ms,
                    codex_status_refresh_min_interval_seconds =
                        EXCLUDED.codex_status_refresh_min_interval_seconds,
                    codex_status_refresh_max_interval_seconds =
                        EXCLUDED.codex_status_refresh_max_interval_seconds,
                    codex_status_account_jitter_max_seconds =
                        EXCLUDED.codex_status_account_jitter_max_seconds,
                    codex_weight_free = EXCLUDED.codex_weight_free,
                    codex_weight_plus = EXCLUDED.codex_weight_plus,
                    codex_weight_pro5x = EXCLUDED.codex_weight_pro5x,
                    codex_weight_pro20x = EXCLUDED.codex_weight_pro20x,
                    kiro_status_refresh_min_interval_seconds =
                        EXCLUDED.kiro_status_refresh_min_interval_seconds,
                    kiro_status_refresh_max_interval_seconds =
                        EXCLUDED.kiro_status_refresh_max_interval_seconds,
                    kiro_status_account_jitter_max_seconds =
                        EXCLUDED.kiro_status_account_jitter_max_seconds,
                    usage_event_flush_batch_size = EXCLUDED.usage_event_flush_batch_size,
                    usage_event_flush_interval_seconds =
                        EXCLUDED.usage_event_flush_interval_seconds,
                    usage_event_flush_max_buffer_bytes =
                        EXCLUDED.usage_event_flush_max_buffer_bytes,
                    duckdb_usage_memory_limit_mib =
                        EXCLUDED.duckdb_usage_memory_limit_mib,
                    duckdb_usage_checkpoint_threshold_mib =
                        EXCLUDED.duckdb_usage_checkpoint_threshold_mib,
                    usage_analytics_retention_days =
                        EXCLUDED.usage_analytics_retention_days,
                    usage_journal_enabled = EXCLUDED.usage_journal_enabled,
                    usage_journal_max_file_bytes = EXCLUDED.usage_journal_max_file_bytes,
                    usage_journal_max_file_age_ms = EXCLUDED.usage_journal_max_file_age_ms,
                    usage_journal_max_files = EXCLUDED.usage_journal_max_files,
                    usage_journal_block_target_uncompressed_bytes =
                        EXCLUDED.usage_journal_block_target_uncompressed_bytes,
                    usage_journal_block_max_events =
                        EXCLUDED.usage_journal_block_max_events,
                    usage_journal_fsync_interval_ms =
                        EXCLUDED.usage_journal_fsync_interval_ms,
                    usage_journal_zstd_level = EXCLUDED.usage_journal_zstd_level,
                    usage_journal_consumer_lease_ms =
                        EXCLUDED.usage_journal_consumer_lease_ms,
                    usage_journal_delete_bad_files =
                        EXCLUDED.usage_journal_delete_bad_files,
                    usage_query_bind_addr = EXCLUDED.usage_query_bind_addr,
                    usage_query_base_url = EXCLUDED.usage_query_base_url,
                    usage_event_maintenance_enabled =
                        EXCLUDED.usage_event_maintenance_enabled,
                    usage_event_maintenance_interval_seconds =
                        EXCLUDED.usage_event_maintenance_interval_seconds,
                    usage_event_detail_retention_days =
                        EXCLUDED.usage_event_detail_retention_days,
                    kiro_cache_kmodels_json = EXCLUDED.kiro_cache_kmodels_json,
                    kiro_billable_model_multipliers_json =
                        EXCLUDED.kiro_billable_model_multipliers_json,
                    kiro_cache_policy_json = EXCLUDED.kiro_cache_policy_json,
                    kiro_context_usage_min_request_tokens =
                        EXCLUDED.kiro_context_usage_min_request_tokens,
                    kiro_compact_trigger_tokens = EXCLUDED.kiro_compact_trigger_tokens,
                    kiro_prefix_cache_mode = EXCLUDED.kiro_prefix_cache_mode,
                    kiro_prefix_cache_max_tokens = EXCLUDED.kiro_prefix_cache_max_tokens,
                    kiro_prefix_cache_entry_ttl_seconds =
                        EXCLUDED.kiro_prefix_cache_entry_ttl_seconds,
                    kiro_conversation_anchor_max_entries =
                        EXCLUDED.kiro_conversation_anchor_max_entries,
                    kiro_conversation_anchor_ttl_seconds =
                        EXCLUDED.kiro_conversation_anchor_ttl_seconds,
                    kiro_thinking_guard_codex_key_id =
                        EXCLUDED.kiro_thinking_guard_codex_key_id,
                    kiro_thinking_guard_keywords_json =
                        EXCLUDED.kiro_thinking_guard_keywords_json,
                    codex_session_affinity_enabled =
                        EXCLUDED.codex_session_affinity_enabled,
                    codex_session_affinity_max_entries =
                        EXCLUDED.codex_session_affinity_max_entries,
                    codex_session_affinity_ttl_seconds =
                        EXCLUDED.codex_session_affinity_ttl_seconds,
                    codex_fallback_affinity_enabled =
                        EXCLUDED.codex_fallback_affinity_enabled,
                    codex_fallback_affinity_ttl_seconds =
                        EXCLUDED.codex_fallback_affinity_ttl_seconds,
                    codex_fallback_affinity_prefix_bytes =
                        EXCLUDED.codex_fallback_affinity_prefix_bytes,
                    codex_fallback_affinity_min_body_bytes =
                        EXCLUDED.codex_fallback_affinity_min_body_bytes,
                    updated_at_ms = EXCLUDED.updated_at_ms,
                    kiro_cache_snapshot_enabled =
                        EXCLUDED.kiro_cache_snapshot_enabled,
                    kiro_cache_snapshot_interval_seconds =
                        EXCLUDED.kiro_cache_snapshot_interval_seconds,
                    kiro_cache_snapshot_ttl_seconds =
                        EXCLUDED.kiro_cache_snapshot_ttl_seconds,
                    kiro_cache_snapshot_max_tokens =
                        EXCLUDED.kiro_cache_snapshot_max_tokens,
                    kiro_cache_snapshot_max_anchor_entries =
                        EXCLUDED.kiro_cache_snapshot_max_anchor_entries,
                    codex_upstream_error_cooldown_seconds =
                        EXCLUDED.codex_upstream_error_cooldown_seconds,
                    kiro_thinking_guard_timeout_ms =
                        EXCLUDED.kiro_thinking_guard_timeout_ms,
                    kiro_thinking_guard_identity_response_zh =
                        EXCLUDED.kiro_thinking_guard_identity_response_zh,
                    kiro_thinking_guard_identity_response_en =
                        EXCLUDED.kiro_thinking_guard_identity_response_en,
                    kiro_thinking_guard_refusal_response_zh =
                        EXCLUDED.kiro_thinking_guard_refusal_response_zh,
                    kiro_thinking_guard_refusal_response_en =
                        EXCLUDED.kiro_thinking_guard_refusal_response_en,
                    kiro_upstream_headers_timeout_ms =
                        EXCLUDED.kiro_upstream_headers_timeout_ms,
                    kiro_stream_idle_timeout_ms =
                        EXCLUDED.kiro_stream_idle_timeout_ms,
                    kiro_auth_refresh_max_concurrency =
                        EXCLUDED.kiro_auth_refresh_max_concurrency,
                    kiro_auth_refresh_per_proxy_max_concurrency =
                        EXCLUDED.kiro_auth_refresh_per_proxy_max_concurrency,
                    dispatch_cache_max_bytes =
                        EXCLUDED.dispatch_cache_max_bytes,
                    codex_usage_pre_subtraction_enabled =
                        EXCLUDED.codex_usage_pre_subtraction_enabled,
                    codex_usage_pre_subtraction_tokens =
                        EXCLUDED.codex_usage_pre_subtraction_tokens,
                    moderation_fallback_base_url =
                        EXCLUDED.moderation_fallback_base_url,
                    moderation_fallback_api_key =
                        EXCLUDED.moderation_fallback_api_key,
                    moderation_fallback_model =
                        EXCLUDED.moderation_fallback_model,
                    global_request_rpm_limit = EXCLUDED.global_request_rpm_limit,
                    moderation_fallback_additional_targets_json = \
                 EXCLUDED.moderation_fallback_additional_targets_json,
                    codex_turn_state_json = EXCLUDED.codex_turn_state_json,
                    proxy_groups_json = EXCLUDED.proxy_groups_json,
                    fallback_services_json = EXCLUDED.fallback_services_json
                WHERE NOT $85::boolean",
                &[
                    &record.id,
                    &record.auth_cache_ttl_seconds,
                    &record.max_request_body_bytes,
                    &record.account_failure_retry_limit,
                    &record.codex_client_version,
                    &record.kiro_channel_max_concurrency,
                    &record.kiro_channel_min_start_interval_ms,
                    &record.codex_status_refresh_min_interval_seconds,
                    &record.codex_status_refresh_max_interval_seconds,
                    &record.codex_status_account_jitter_max_seconds,
                    &record.codex_weight_free,
                    &record.codex_weight_plus,
                    &record.codex_weight_pro5x,
                    &record.codex_weight_pro20x,
                    &record.kiro_status_refresh_min_interval_seconds,
                    &record.kiro_status_refresh_max_interval_seconds,
                    &record.kiro_status_account_jitter_max_seconds,
                    &record.usage_event_flush_batch_size,
                    &record.usage_event_flush_interval_seconds,
                    &record.usage_event_flush_max_buffer_bytes,
                    &record.duckdb_usage_memory_limit_mib,
                    &record.duckdb_usage_checkpoint_threshold_mib,
                    &record.usage_analytics_retention_days,
                    &record.usage_journal_enabled,
                    &record.usage_journal_max_file_bytes,
                    &record.usage_journal_max_file_age_ms,
                    &record.usage_journal_max_files,
                    &record.usage_journal_block_target_uncompressed_bytes,
                    &record.usage_journal_block_max_events,
                    &record.usage_journal_fsync_interval_ms,
                    &record.usage_journal_zstd_level,
                    &record.usage_journal_consumer_lease_ms,
                    &(record.usage_journal_delete_bad_files as i64),
                    &record.usage_query_bind_addr,
                    &record.usage_query_base_url,
                    &record.usage_event_maintenance_enabled,
                    &record.usage_event_maintenance_interval_seconds,
                    &record.usage_event_detail_retention_days,
                    &record.kiro_cache_kmodels_json,
                    &record.kiro_billable_model_multipliers_json,
                    &record.kiro_cache_policy_json,
                    &record.kiro_context_usage_min_request_tokens,
                    &record.kiro_compact_trigger_tokens,
                    &record.kiro_prefix_cache_mode,
                    &record.kiro_prefix_cache_max_tokens,
                    &record.kiro_prefix_cache_entry_ttl_seconds,
                    &record.kiro_conversation_anchor_max_entries,
                    &record.kiro_conversation_anchor_ttl_seconds,
                    &record.kiro_thinking_guard_codex_key_id,
                    &record.kiro_thinking_guard_keywords_json,
                    &record.codex_session_affinity_enabled,
                    &record.codex_session_affinity_max_entries,
                    &record.codex_session_affinity_ttl_seconds,
                    &record.codex_fallback_affinity_enabled,
                    &record.codex_fallback_affinity_ttl_seconds,
                    &record.codex_fallback_affinity_prefix_bytes,
                    &record.codex_fallback_affinity_min_body_bytes,
                    &record.updated_at_ms,
                    &record.kiro_cache_snapshot_enabled,
                    &record.kiro_cache_snapshot_interval_seconds,
                    &record.kiro_cache_snapshot_ttl_seconds,
                    &record.kiro_cache_snapshot_max_tokens,
                    &record.kiro_cache_snapshot_max_anchor_entries,
                    &record.codex_upstream_error_cooldown_seconds,
                    &record.kiro_thinking_guard_timeout_ms,
                    &record.kiro_thinking_guard_identity_response_zh,
                    &record.kiro_thinking_guard_identity_response_en,
                    &record.kiro_thinking_guard_refusal_response_zh,
                    &record.kiro_thinking_guard_refusal_response_en,
                    &record.kiro_upstream_headers_timeout_ms,
                    &record.kiro_stream_idle_timeout_ms,
                    &record.kiro_auth_refresh_max_concurrency,
                    &record.kiro_auth_refresh_per_proxy_max_concurrency,
                    &record.dispatch_cache_max_bytes,
                    &record.codex_usage_pre_subtraction_enabled,
                    &record.codex_usage_pre_subtraction_tokens,
                    &record.moderation_fallback_base_url,
                    &record.moderation_fallback_api_key,
                    &record.moderation_fallback_model,
                    &record.global_request_rpm_limit,
                    &fallback_targets_json,
                    &turn_state_json,
                    &proxy_groups_json,
                    &fallback_services_json,
                    &insert_only,
                ],
            )
            .await
            .context("upsert postgres runtime config")?;
        if changed == 0 {
            return Ok(false);
        }
        self.publish_runtime_config_record(record).await;
        Ok(true)
    }

    async fn publish_runtime_config_record(&self, record: &RuntimeConfigRecord) {
        self.apply_local_runtime_config(record.clone());
        self.store_runtime_config_record_cached(Some(record)).await;
        self.bump_dispatch_generation(core_store::PROVIDER_CODEX)
            .await;
        self.bump_dispatch_generation(core_store::PROVIDER_KIRO)
            .await;
    }
}
#[async_trait]
impl AdminConfigStore for PostgresControlRepository {
    async fn bootstrap_codex_turn_state_proxy_group(
        &self,
        available_proxy_ids: &[String],
    ) -> anyhow::Result<bool> {
        if available_proxy_ids.is_empty() {
            return Ok(false);
        }
        let existing = self.load_runtime_config_record().await?;
        let mut record = existing.clone().unwrap_or_default();
        if !record.codex_turn_state.collection_enabled
            || record.codex_turn_state.proxy_group_id.is_some()
            || !record.proxy_groups.is_empty()
        {
            return Ok(false);
        }
        // Include configured accounts regardless of temporary account health:
        // their bound proxy slots can still serve other accounts' probes.
        // Direct accounts never contribute their otherwise stale fixed ID.
        let available = serde_json::to_string(available_proxy_ids)?;
        let rows = self
            .client
            .query(
                "SELECT DISTINCT proxy_id FROM (
                SELECT CASE COALESCE(NULLIF(BTRIM(a.settings_json ->> 'proxy_mode'), ''), \
                 'inherit')
                    WHEN 'fixed' THEN NULLIF(BTRIM(a.settings_json ->> 'proxy_config_id'), '')
                    WHEN 'none' THEN NULL
                    WHEN 'direct' THEN NULL
                    ELSE b.proxy_config_id
                END AS proxy_id
                FROM llm_codex_accounts a
                LEFT JOIN llm_proxy_bindings b ON b.provider_type = 'codex'
             ) bindings
             WHERE proxy_id IN (SELECT jsonb_array_elements_text($1::jsonb))
               AND EXISTS (
                 SELECT 1 FROM llm_keys k
                 LEFT JOIN llm_key_route_config r ON r.key_id = k.key_id
                 WHERE k.provider_type = 'codex' AND k.status = 'active'
                   AND COALESCE(r.codex_turn_state_enabled, FALSE)
               )
             ORDER BY proxy_id",
                &[&available],
            )
            .await
            .context("load Codex account proxies for default turn-state group")?;
        let ids: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
        if ids.is_empty() {
            return Ok(false);
        }
        let group = core_store::ProxyGroup {
            id: "codex-turn-state-default".into(),
            name: "Codex 账号默认采集组".into(),
            enabled: true,
            proxy_config_ids: ids,
            proxy_weights: Default::default(),
        };
        core_store::validate_proxy_groups(std::slice::from_ref(&group))
            .map_err(anyhow::Error::msg)?;
        record.codex_turn_state.proxy_group_id = Some(group.id.clone());
        record.proxy_groups = vec![group];
        record.updated_at_ms = chrono::Utc::now().timestamp_millis();
        if existing.is_none() && self.write_runtime_config_record(&record, true).await? {
            return Ok(true);
        }
        let groups = serde_json::to_string(&record.proxy_groups)?;
        // Compare against current DB state, not a cached config snapshot, and
        // only update the two bootstrap fields. Concurrent collectors converge;
        // an operator's chosen group and unrelated settings are never overwritten.
        let changed = self
            .client
            .execute(
                "UPDATE llm_runtime_config
             SET proxy_groups_json = $1,
                 codex_turn_state_json = jsonb_set(codex_turn_state_json::jsonb, \
                 '{proxy_group_id}', $2::jsonb)::text,
                 updated_at_ms = $3
             WHERE id = 'default' AND proxy_groups_json::jsonb = '[]'::jsonb
               AND codex_turn_state_json::jsonb ->> 'proxy_group_id' IS NULL
               AND COALESCE((codex_turn_state_json::jsonb ->> 'collection_enabled')::boolean, \
                 FALSE)
               AND EXISTS (
                 SELECT 1 FROM llm_keys k
                 LEFT JOIN llm_key_route_config r ON r.key_id = k.key_id
                 WHERE k.provider_type = 'codex' AND k.status = 'active'
                   AND COALESCE(r.codex_turn_state_enabled, FALSE)
               )",
                &[
                    &groups,
                    &serde_json::to_string(&record.codex_turn_state.proxy_group_id)?,
                    &record.updated_at_ms,
                ],
            )
            .await
            .context("bootstrap default turn-state proxy group")?;
        if changed == 0 {
            return Ok(false);
        }
        if let Some(saved) = self.load_runtime_config_record().await? {
            self.publish_runtime_config_record(&saved).await;
        }
        Ok(true)
    }

    async fn get_admin_runtime_config(&self) -> anyhow::Result<AdminRuntimeConfig> {
        let record = self
            .load_runtime_config_record_cached()
            .await?
            .unwrap_or_default();
        Ok(record.to_admin_runtime_config())
    }

    async fn update_admin_runtime_config(
        &self,
        config: AdminRuntimeConfig,
    ) -> anyhow::Result<AdminRuntimeConfig> {
        let mut record = self
            .load_runtime_config_record_cached()
            .await?
            .unwrap_or_default();
        record.apply_admin_runtime_config(&config);
        self.upsert_runtime_config_record(&record).await?;
        Ok(record.to_admin_runtime_config())
    }
}
