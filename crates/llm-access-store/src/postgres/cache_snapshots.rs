//! Per-key request snapshots for Codex and Kiro candidate resolution.
//!
//! Used by non-API processes (usage-worker, image gateway). The API request
//! path reads the in-process replica instead. A snapshot is the key's routing
//! config plus selected account names, stored in Valkey under the current
//! dispatch generation. A miss coalesces into one Postgres rebuild; a waiter
//! that times out uses SQL ≤10 schedulable accounts instead of a second
//! rebuild.

use std::time::Instant;

use anyhow::Context;
use llm_access_core::store::{self as core_store, CodexRouteResolveTiming, KiroRouteResolveTiming};
use serde::{de::DeserializeOwned, Serialize};

use super::{
    cache_coalesce::{CachedSnapshotFill, CoalesceError, Coalesced},
    cache_convert::{cached_authenticated_key_from_bundle, effective_kiro_cache_policy_json},
    elapsed_ms,
    json::{decode_optional_json, non_negative_i64_to_u64},
    PostgresControlRepository, ROUTE_FALLBACK_ACCOUNT_LIMIT,
};

trait CachedRequestSnapshot: Serialize + DeserializeOwned + Clone + Send + Sync {
    const PROVIDER: &'static str;

    fn generation(&self) -> i64;
}

impl CachedRequestSnapshot for crate::request_cache::CachedCodexRequestSnapshot {
    const PROVIDER: &'static str = core_store::PROVIDER_CODEX;

    fn generation(&self) -> i64 {
        self.generation
    }
}

impl CachedRequestSnapshot for crate::request_cache::CachedKiroRequestSnapshot {
    const PROVIDER: &'static str = core_store::PROVIDER_KIRO;

    fn generation(&self) -> i64 {
        self.generation
    }
}

impl PostgresControlRepository {
    pub(super) async fn load_codex_request_snapshot_cached(
        &self,
        key_id: &str,
        timing: &mut CodexRouteResolveTiming,
    ) -> anyhow::Result<Option<crate::request_cache::CachedCodexRequestSnapshot>> {
        if self.request_cache.is_none() {
            return self.build_codex_request_snapshot(key_id, 0).await;
        }
        let generation = self
            .current_dispatch_generation(core_store::PROVIDER_CODEX)
            .await;
        if let Some(snapshot) = self
            .read_request_snapshot_if_current::<crate::request_cache::CachedCodexRequestSnapshot>(
                key_id, generation,
            )
            .await?
        {
            return Ok(Some(snapshot));
        }
        match self
            .rebuilds
            .codex_snapshots
            .clone()
            .run(format!("codex-snap:{key_id}:{generation}"), || async {
                self.rebuild_and_store_request_snapshot(key_id, generation, || async {
                    self.build_codex_request_snapshot(key_id, generation).await
                })
                .await
            })
            .await
        {
            Ok(coalesced) => Ok(coalesced.value.snapshot),
            Err(err) => {
                self.fallback_codex_request_snapshot(key_id, generation, timing, err)
                    .await
            },
        }
    }

    /// Snapshot load with generation GET / cache GET / coalesce / SQL fallback
    /// timings recorded on `KiroRouteResolveTiming`.
    pub(super) async fn load_kiro_request_snapshot_cached(
        &self,
        key_id: &str,
        timing: &mut KiroRouteResolveTiming,
    ) -> anyhow::Result<Option<crate::request_cache::CachedKiroRequestSnapshot>> {
        if self.request_cache.is_none() {
            let rebuild_started = Instant::now();
            let snapshot = self.build_kiro_request_snapshot(key_id, 0).await?;
            timing.snapshot_rebuild_ms = elapsed_ms(rebuild_started);
            timing.snapshot_cache_hit = false;
            timing.snapshot_ms = timing.snapshot_rebuild_ms;
            return Ok(snapshot);
        }
        let generation_started = Instant::now();
        let generation = self
            .current_dispatch_generation(core_store::PROVIDER_KIRO)
            .await;
        timing.generation_ms = timing
            .generation_ms
            .saturating_add(elapsed_ms(generation_started));
        let get_started = Instant::now();
        match self
            .read_request_snapshot_if_current::<crate::request_cache::CachedKiroRequestSnapshot>(
                key_id, generation,
            )
            .await?
        {
            Some(snapshot) => {
                timing.snapshot_cache_get_ms = elapsed_ms(get_started);
                timing.snapshot_cache_hit = true;
                timing.snapshot_ms = timing.snapshot_cache_get_ms;
                return Ok(Some(snapshot));
            },
            None => {
                timing.snapshot_cache_get_ms = elapsed_ms(get_started);
            },
        }
        let coalesce_started = Instant::now();
        match self
            .rebuilds
            .kiro_snapshots
            .clone()
            .run(format!("kiro-snap:{key_id}:{generation}"), || async {
                self.rebuild_and_store_request_snapshot(key_id, generation, || async {
                    self.build_kiro_request_snapshot(key_id, generation).await
                })
                .await
            })
            .await
        {
            Ok(coalesced) => {
                apply_kiro_snapshot_fill_timing(timing, &coalesced, elapsed_ms(coalesce_started));
                Ok(coalesced.value.snapshot)
            },
            Err(err) => {
                record_kiro_snapshot_coalesce_error(timing, &err, elapsed_ms(coalesce_started));
                self.fallback_kiro_request_snapshot(key_id, generation, timing, err)
                    .await
            },
        }
    }

    async fn build_codex_request_snapshot(
        &self,
        key_id: &str,
        generation: i64,
    ) -> anyhow::Result<Option<crate::request_cache::CachedCodexRequestSnapshot>> {
        let Some((bundle, runtime_config, selected_account_names)) = self
            .load_snapshot_inputs(core_store::PROVIDER_CODEX, key_id, None)
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(self.codex_request_snapshot_from_bundle(
            bundle,
            runtime_config,
            generation,
            selected_account_names,
        )))
    }

    fn codex_request_snapshot_from_bundle(
        &self,
        bundle: crate::records::KeyBundle,
        runtime_config: crate::records::RuntimeConfigRecord,
        generation: i64,
        selected_account_names: Vec<String>,
    ) -> crate::request_cache::CachedCodexRequestSnapshot {
        crate::request_cache::CachedCodexRequestSnapshot {
            key: cached_authenticated_key_from_bundle(&bundle),
            generation,
            key_updated_at_ms: bundle.key.updated_at_ms,
            route_strategy: bundle
                .route
                .route_strategy
                .clone()
                .unwrap_or_else(|| "auto".to_string()),
            account_group_id_at_event: bundle.route.account_group_id.clone(),
            selected_account_names,
            request_max_concurrency: bundle
                .route
                .request_max_concurrency
                .and_then(non_negative_i64_to_u64),
            request_min_start_interval_ms: bundle
                .route
                .request_min_start_interval_ms
                .and_then(non_negative_i64_to_u64),
            moderation_enabled: bundle.route.moderation_enabled,
            codex_fast_enabled: bundle.route.codex_fast_enabled,
            codex_fast_mode: bundle.route.codex_fast_mode,
            codex_strict_session_rejection_enabled: bundle
                .route
                .codex_strict_session_rejection_enabled,
            codex_image_generation_enabled: bundle.route.codex_image_generation_enabled,
            codex_image_direct_generation_enabled: bundle
                .route
                .codex_image_direct_generation_enabled,
            codex_weight_free: runtime_config.codex_weight_free,
            codex_weight_plus: runtime_config.codex_weight_plus,
            codex_weight_pro5x: runtime_config.codex_weight_pro5x,
            codex_weight_pro20x: runtime_config.codex_weight_pro20x,
        }
    }

    async fn build_kiro_request_snapshot(
        &self,
        key_id: &str,
        generation: i64,
    ) -> anyhow::Result<Option<crate::request_cache::CachedKiroRequestSnapshot>> {
        let Some((bundle, runtime_config, selected_account_names)) = self
            .load_snapshot_inputs(core_store::PROVIDER_KIRO, key_id, None)
            .await?
        else {
            return Ok(None);
        };
        self.kiro_request_snapshot_from_bundle(
            bundle,
            runtime_config,
            generation,
            selected_account_names,
        )
        .await
    }

    async fn kiro_request_snapshot_from_bundle(
        &self,
        bundle: crate::records::KeyBundle,
        runtime_config: crate::records::RuntimeConfigRecord,
        generation: i64,
        selected_account_names: Vec<String>,
    ) -> anyhow::Result<Option<crate::request_cache::CachedKiroRequestSnapshot>> {
        let model_group_preferred_account_names = self
            .resolve_kiro_model_group_preferred_account_names(
                &bundle.route,
                &selected_account_names,
            )
            .await?;
        let model_group_preference_group_ids = core_store::normalize_kiro_model_group_preferences(
            decode_optional_json(bundle.route.kiro_model_group_preferences_json.as_deref())
                .unwrap_or_default(),
        );
        let model_channel_preferences = core_store::normalize_kiro_model_channel_preferences(
            decode_optional_json(bundle.route.kiro_model_channel_preferences_json.as_deref())
                .unwrap_or_default(),
        );
        let cache_policy_json = effective_kiro_cache_policy_json(
            &runtime_config.kiro_cache_policy_json,
            bundle.route.kiro_cache_policy_override_json.as_deref(),
        )?;
        Ok(Some(crate::request_cache::CachedKiroRequestSnapshot {
            key: cached_authenticated_key_from_bundle(&bundle),
            generation,
            key_updated_at_ms: bundle.key.updated_at_ms,
            route_strategy: bundle
                .route
                .route_strategy
                .clone()
                .unwrap_or_else(|| "auto".to_string()),
            account_group_id_at_event: bundle.route.account_group_id.clone(),
            selected_account_names,
            preferred_pool_strategy: bundle.route.preferred_pool_strategy.clone(),
            anthropic_upstream_pool_mode: core_store::canonical_anthropic_upstream_pool_mode(Some(
                &bundle.route.kiro_anthropic_upstream_pool_mode,
            )),
            model_group_preferred_account_names,
            model_group_preference_group_ids,
            model_channel_preferences,
            request_max_concurrency: bundle
                .route
                .request_max_concurrency
                .and_then(non_negative_i64_to_u64),
            request_min_start_interval_ms: bundle
                .route
                .request_min_start_interval_ms
                .and_then(non_negative_i64_to_u64),
            moderation_enabled: bundle.route.moderation_enabled,
            request_validation_enabled: bundle.route.kiro_request_validation_enabled,
            cache_estimation_enabled: bundle.route.kiro_cache_estimation_enabled,
            zero_cache_debug_enabled: bundle.route.kiro_zero_cache_debug_enabled,
            full_request_logging_enabled: bundle.route.kiro_full_request_logging_enabled,
            policy_fallback_enabled: bundle.route.kiro_policy_fallback_enabled,
            policy_fallback_model: bundle.route.kiro_policy_fallback_model.clone(),
            remote_media_resolution_enabled: bundle.route.kiro_remote_media_resolution_enabled,
            latency_routing_enabled: bundle.route.kiro_latency_routing_enabled,
            thinking_guard_enabled: bundle.route.kiro_thinking_guard_enabled,
            model_name_map_json: bundle
                .route
                .model_name_map_json
                .clone()
                .unwrap_or_else(|| "{}".to_string()),
            cache_kmodels_json: runtime_config.kiro_cache_kmodels_json.clone(),
            cache_policy_json,
            cache_policy_override_json: bundle.route.kiro_cache_policy_override_json.clone(),
            context_usage_min_request_tokens: runtime_config
                .kiro_context_usage_min_request_tokens
                .max(0) as u64,
            compact_trigger_tokens: runtime_config.kiro_compact_trigger_tokens.max(0) as u64,
            upstream_headers_timeout_ms: runtime_config.kiro_upstream_headers_timeout_ms.max(0)
                as u64,
            stream_idle_timeout_ms: runtime_config.kiro_stream_idle_timeout_ms.max(0) as u64,
            rate_limit_cooldown_seconds: runtime_config.kiro_rate_limit_cooldown_seconds as u64,
            prefix_cache_mode: runtime_config.kiro_prefix_cache_mode.clone(),
            prefix_cache_max_tokens: runtime_config.kiro_prefix_cache_max_tokens.max(0) as u64,
            prefix_cache_entry_ttl_seconds: runtime_config
                .kiro_prefix_cache_entry_ttl_seconds
                .max(0) as u64,
            conversation_anchor_max_entries: runtime_config
                .kiro_conversation_anchor_max_entries
                .max(0) as u64,
            conversation_anchor_ttl_seconds: runtime_config
                .kiro_conversation_anchor_ttl_seconds
                .max(0) as u64,
            billable_model_multipliers_json: bundle
                .route
                .kiro_billable_model_multipliers_override_json
                .clone()
                .unwrap_or_else(|| runtime_config.kiro_billable_model_multipliers_json.clone()),
            billable_model_multipliers_override_json: bundle
                .route
                .kiro_billable_model_multipliers_override_json
                .clone(),
            status_refresh_interval_seconds: runtime_config
                .kiro_status_refresh_max_interval_seconds
                .max(0) as u64,
        }))
    }

    async fn read_request_snapshot_if_current<S: CachedRequestSnapshot>(
        &self,
        key_id: &str,
        generation: i64,
    ) -> anyhow::Result<Option<S>> {
        let cache = self.request_cache.as_ref().with_context(|| {
            format!("request cache missing during {} snapshot read", S::PROVIDER)
        })?;
        let cache_key = cache.request_snapshot_key(S::PROVIDER, key_id);
        match cache.get_json::<S>(&cache_key).await {
            Ok(Some(snapshot)) if snapshot.generation() == generation => Ok(Some(snapshot)),
            Ok(_) => Ok(None),
            Err(err) => {
                tracing::warn!(
                    provider = S::PROVIDER,
                    key = %cache_key,
                    error = %err,
                    "request cache snapshot read failed; rebuilding from postgres"
                );
                Ok(None)
            },
        }
    }

    async fn rebuild_and_store_request_snapshot<S, F, Fut>(
        &self,
        key_id: &str,
        generation: i64,
        build: F,
    ) -> anyhow::Result<CachedSnapshotFill<S>>
    where
        S: CachedRequestSnapshot,
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<Option<S>>>,
    {
        if let Some(snapshot) = self
            .read_request_snapshot_if_current::<S>(key_id, generation)
            .await?
        {
            return Ok(CachedSnapshotFill {
                snapshot: Some(snapshot),
                postgres_ms: 0,
                write_ms: 0,
            });
        }
        let cache = self.request_cache.as_ref().with_context(|| {
            format!("request cache missing during {} snapshot rebuild", S::PROVIDER)
        })?;
        let cache_key = cache.request_snapshot_key(S::PROVIDER, key_id);
        let postgres_started = Instant::now();
        let snapshot = build().await?;
        let postgres_ms = elapsed_ms(postgres_started);
        let mut write_ms = 0;
        if let Some(snapshot_ref) = snapshot.as_ref() {
            let write_started = Instant::now();
            if let Err(err) = cache
                .set_json(&cache_key, snapshot_ref, cache.request_snapshot_ttl(S::PROVIDER, key_id))
                .await
            {
                tracing::warn!(
                    provider = S::PROVIDER,
                    key = %cache_key,
                    error = %err,
                    "request cache snapshot write failed"
                );
            }
            write_ms = elapsed_ms(write_started);
        }
        Ok(CachedSnapshotFill {
            snapshot,
            postgres_ms,
            write_ms,
        })
    }

    async fn fallback_codex_request_snapshot(
        &self,
        key_id: &str,
        generation: i64,
        timing: &mut CodexRouteResolveTiming,
        err: CoalesceError,
    ) -> anyhow::Result<Option<crate::request_cache::CachedCodexRequestSnapshot>> {
        let started = Instant::now();
        timing.route_fallback = true;
        timing.route_fallback_reason = err.snapshot_reason().to_string();
        let Some((bundle, runtime_config, selected_account_names)) = self
            .load_snapshot_inputs(
                core_store::PROVIDER_CODEX,
                key_id,
                Some(ROUTE_FALLBACK_ACCOUNT_LIMIT),
            )
            .await?
        else {
            timing.route_fallback_ms = elapsed_ms(started);
            return Ok(None);
        };
        timing.route_fallback_account_count = selected_account_names.len() as u64;
        let snapshot = self.codex_request_snapshot_from_bundle(
            bundle,
            runtime_config,
            generation,
            selected_account_names,
        );
        timing.route_fallback_ms = elapsed_ms(started);
        Ok(Some(snapshot))
    }

    async fn fallback_kiro_request_snapshot(
        &self,
        key_id: &str,
        generation: i64,
        timing: &mut KiroRouteResolveTiming,
        err: CoalesceError,
    ) -> anyhow::Result<Option<crate::request_cache::CachedKiroRequestSnapshot>> {
        let started = Instant::now();
        timing.route_fallback = true;
        timing.route_fallback_reason = err.snapshot_reason().to_string();
        let Some((bundle, runtime_config, selected_account_names)) = self
            .load_snapshot_inputs(
                core_store::PROVIDER_KIRO,
                key_id,
                Some(ROUTE_FALLBACK_ACCOUNT_LIMIT),
            )
            .await?
        else {
            timing.route_fallback_ms = elapsed_ms(started);
            return Ok(None);
        };
        timing.route_fallback_account_count = selected_account_names.len() as u64;
        let snapshot = self
            .kiro_request_snapshot_from_bundle(
                bundle,
                runtime_config,
                generation,
                selected_account_names,
            )
            .await?;
        timing.route_fallback_ms = elapsed_ms(started);
        timing.snapshot_cache_hit = false;
        finish_kiro_snapshot_ms(timing);
        Ok(snapshot)
    }

    /// Load the key bundle, runtime config, and selected account names.
    ///
    /// `fallback_limit = None` lists every active account and applies the key
    /// route config. `Some(limit)` skips the full list and SQL-filters at most
    /// `limit` currently schedulable accounts in the key's scope.
    pub(super) async fn load_snapshot_inputs(
        &self,
        provider: &str,
        key_id: &str,
        fallback_limit: Option<i64>,
    ) -> anyhow::Result<
        Option<(crate::records::KeyBundle, crate::records::RuntimeConfigRecord, Vec<String>)>,
    > {
        let Some(bundle) = self.load_key_bundle_by_id(key_id).await? else {
            return Ok(None);
        };
        if bundle.key.provider_type != provider {
            return Ok(None);
        }
        let runtime_config = self
            .load_runtime_config_record_cached()
            .await?
            .unwrap_or_default();
        let selected_account_names = match fallback_limit {
            Some(limit) => {
                let scoped_names = self
                    .resolve_route_account_names(provider, &bundle.route, Vec::new())
                    .await?;
                let filter =
                    if scoped_names.is_empty() { None } else { Some(scoped_names.as_slice()) };
                self.list_schedulable_account_names(provider, filter, limit)
                    .await?
            },
            None => {
                let active_names = self.list_active_account_names(provider).await?;
                self.resolve_route_account_names(provider, &bundle.route, active_names)
                    .await?
            },
        };
        Ok(Some((bundle, runtime_config, selected_account_names)))
    }

    async fn list_active_account_names(&self, provider: &str) -> anyhow::Result<Vec<String>> {
        match provider {
            core_store::PROVIDER_CODEX => Ok(self
                .list_codex_route_candidate_rows()
                .await?
                .into_iter()
                .filter(|row| row.status == core_store::KEY_STATUS_ACTIVE)
                .map(|row| row.account_name)
                .collect()),
            core_store::PROVIDER_KIRO => Ok(self
                .list_kiro_route_candidate_rows()
                .await?
                .into_iter()
                .filter(|row| row.status == core_store::KEY_STATUS_ACTIVE && !row.disabled)
                .map(|row| row.account_name)
                .collect()),
            _ => Ok(Vec::new()),
        }
    }

    async fn list_schedulable_account_names(
        &self,
        provider: &str,
        filter: Option<&[String]>,
        limit: i64,
    ) -> anyhow::Result<Vec<String>> {
        match provider {
            core_store::PROVIDER_CODEX => Ok(self
                .list_codex_schedulable_route_candidate_rows(filter, limit)
                .await?
                .into_iter()
                .map(|row| row.account_name)
                .collect()),
            core_store::PROVIDER_KIRO => Ok(self
                .list_kiro_schedulable_route_candidate_rows(filter, limit)
                .await?
                .into_iter()
                .map(|row| row.account_name)
                .collect()),
            _ => Ok(Vec::new()),
        }
    }
}

fn apply_kiro_snapshot_fill_timing<S>(
    timing: &mut KiroRouteResolveTiming,
    coalesced: &Coalesced<CachedSnapshotFill<S>>,
    elapsed_ms_total: i64,
) {
    if coalesced.joined {
        timing.snapshot_coalesced = true;
        timing.snapshot_coalesce_wait_ms = timing
            .snapshot_coalesce_wait_ms
            .saturating_add(elapsed_ms_total);
        timing.snapshot_cache_hit = false;
    } else {
        timing.snapshot_rebuild_ms = timing
            .snapshot_rebuild_ms
            .saturating_add(coalesced.value.postgres_ms);
        timing.snapshot_cache_set_ms = timing
            .snapshot_cache_set_ms
            .saturating_add(coalesced.value.write_ms);
        timing.snapshot_cache_hit =
            coalesced.value.postgres_ms == 0 && coalesced.value.write_ms == 0;
    }
    finish_kiro_snapshot_ms(timing);
}

fn record_kiro_snapshot_coalesce_error(
    timing: &mut KiroRouteResolveTiming,
    err: &CoalesceError,
    elapsed_ms_total: i64,
) {
    match err {
        CoalesceError::WaitTimedOut | CoalesceError::WaitFailed => {
            timing.snapshot_coalesced = true;
            timing.snapshot_coalesce_wait_ms = timing
                .snapshot_coalesce_wait_ms
                .saturating_add(elapsed_ms_total);
        },
        CoalesceError::Rebuild(_) => {
            timing.snapshot_rebuild_ms =
                timing.snapshot_rebuild_ms.saturating_add(elapsed_ms_total);
        },
    }
    timing.snapshot_cache_hit = false;
    finish_kiro_snapshot_ms(timing);
}

fn finish_kiro_snapshot_ms(timing: &mut KiroRouteResolveTiming) {
    timing.snapshot_ms = timing
        .snapshot_cache_get_ms
        .saturating_add(timing.snapshot_rebuild_ms)
        .saturating_add(timing.snapshot_cache_set_ms)
        .saturating_add(timing.snapshot_coalesce_wait_ms);
}

#[cfg(test)]
mod tests {
    use llm_access_core::store::KiroRouteResolveTiming;

    use super::{
        super::cache_coalesce::{CachedSnapshotFill, CoalesceError, Coalesced},
        apply_kiro_snapshot_fill_timing, finish_kiro_snapshot_ms,
        record_kiro_snapshot_coalesce_error,
    };

    #[test]
    fn snapshot_fill_timing_splits_leader_postgres_from_cache_set() {
        let mut timing = KiroRouteResolveTiming {
            snapshot_cache_get_ms: 4,
            ..KiroRouteResolveTiming::default()
        };
        apply_kiro_snapshot_fill_timing(
            &mut timing,
            &Coalesced {
                value: CachedSnapshotFill {
                    snapshot: None::<()>,
                    postgres_ms: 20,
                    write_ms: 7,
                },
                joined: false,
            },
            27,
        );
        assert!(!timing.snapshot_cache_hit);
        assert!(!timing.snapshot_coalesced);
        assert_eq!(timing.snapshot_rebuild_ms, 20);
        assert_eq!(timing.snapshot_cache_set_ms, 7);
        assert_eq!(timing.snapshot_coalesce_wait_ms, 0);
        assert_eq!(timing.snapshot_ms, 31);
    }

    #[test]
    fn snapshot_fill_timing_records_waiter_elapsed_as_coalesce_wait() {
        let mut timing = KiroRouteResolveTiming {
            snapshot_cache_get_ms: 3,
            ..KiroRouteResolveTiming::default()
        };
        apply_kiro_snapshot_fill_timing(
            &mut timing,
            &Coalesced {
                value: CachedSnapshotFill {
                    snapshot: None::<()>,
                    postgres_ms: 40,
                    write_ms: 8,
                },
                joined: true,
            },
            41,
        );
        assert!(!timing.snapshot_cache_hit);
        assert!(timing.snapshot_coalesced);
        assert_eq!(timing.snapshot_rebuild_ms, 0);
        assert_eq!(timing.snapshot_cache_set_ms, 0);
        assert_eq!(timing.snapshot_coalesce_wait_ms, 41);
        assert_eq!(timing.snapshot_ms, 44);
    }

    #[test]
    fn snapshot_coalesce_error_records_wait_before_sql_fallback() {
        let mut timing = KiroRouteResolveTiming {
            snapshot_cache_get_ms: 2,
            ..KiroRouteResolveTiming::default()
        };
        record_kiro_snapshot_coalesce_error(&mut timing, &CoalesceError::WaitTimedOut, 2_000);
        assert!(timing.snapshot_coalesced);
        assert_eq!(timing.snapshot_coalesce_wait_ms, 2_000);
        assert_eq!(timing.snapshot_rebuild_ms, 0);
        timing.route_fallback_ms = 15;
        finish_kiro_snapshot_ms(&mut timing);
        assert_eq!(timing.snapshot_ms, 2_002);
    }
}
