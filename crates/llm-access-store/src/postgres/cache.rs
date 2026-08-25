//! Request-path caching layer: cached loads/builds of runtime config,
//! proxy configs, rate-limit status, authenticated keys, request snapshots
//! and per-provider account views, plus their invalidation.

use std::{collections::BTreeMap, sync::Arc, time::Instant};

use anyhow::Context;
use llm_access_core::store::{
    self as core_store, AdminKiroStatusCacheUpdate, AdminProxyBinding, AdminProxyConfig,
    AuthenticatedKey, CodexRateLimitStatus, CodexRouteResolveTiming, KiroRouteResolveTiming,
};
use sha2::{Digest, Sha256};

use super::{
    cache_coalesce::{CachedAccountViewFill, CoalesceError, Coalesced},
    cache_convert::{
        authenticated_key_from_cached, build_cached_kiro_account_view,
        cached_authenticated_key_from_bundle, cached_authenticated_key_from_value,
        cached_proxy_from_option, effective_kiro_cache_policy_json,
    },
    decode::decode_codex_account_settings,
    json::{decode_optional_json, non_negative_i64_to_u64},
    proxy_support::resolve_provider_proxy_config_from_context,
    CachedCodexRateLimitStatus, CodexRouteCandidateRow, PostgresControlRepository,
    ProviderProxyResolutionContext, CODEX_STATUS_CACHE_TTL,
};

const ACCOUNT_VIEW_STAMPEDE_FILL_ALL_THRESHOLD: usize = 16;
const ROUTE_FALLBACK_ACCOUNT_LIMIT: i64 = 10;

impl PostgresControlRepository {
    pub(super) async fn load_admin_proxy_configs_cached(
        &self,
    ) -> anyhow::Result<Vec<AdminProxyConfig>> {
        let Some(cache) = self.request_cache.as_ref() else {
            return self.list_admin_proxy_configs_rows().await;
        };
        let generation = self.current_proxy_metadata_generation().await;
        let scope = self.proxy_scope.cache_key_segment();
        let cache_key = cache.proxy_configs_key(scope);
        match cache
            .get_json::<crate::request_cache::CachedProxyConfigsLookup>(&cache_key)
            .await
        {
            Ok(Some(lookup)) if lookup.generation == generation => return Ok(lookup.configs),
            Ok(Some(_)) => {},
            Ok(None) => {},
            Err(err) => {
                tracing::warn!(
                    key = %cache_key,
                    error = %err,
                    "request cache proxy-configs read failed; falling back to postgres"
                );
            },
        }
        let configs = self.list_admin_proxy_configs_rows().await?;
        let lookup = crate::request_cache::CachedProxyConfigsLookup {
            generation,
            configs: configs.clone(),
        };
        if let Err(err) = cache
            .set_json(&cache_key, &lookup, cache.proxy_configs_ttl(scope))
            .await
        {
            tracing::warn!(
                key = %cache_key,
                error = %err,
                "request cache proxy-configs write failed"
            );
        }
        Ok(configs)
    }

    pub(super) async fn load_admin_proxy_binding_cached(
        &self,
        provider_type: &str,
    ) -> anyhow::Result<AdminProxyBinding> {
        let Some(cache) = self.request_cache.as_ref() else {
            return self.load_admin_proxy_binding_row(provider_type).await;
        };
        let generation = self.current_dispatch_generation(provider_type).await;
        let scope = self.proxy_scope.cache_key_segment();
        let cache_key = cache.proxy_binding_key(provider_type, scope);
        match cache
            .get_json::<crate::request_cache::CachedProxyBindingLookup>(&cache_key)
            .await
        {
            Ok(Some(lookup)) if lookup.generation == generation => return Ok(lookup.binding),
            Ok(Some(_)) => {},
            Ok(None) => {},
            Err(err) => {
                tracing::warn!(
                    provider = provider_type,
                    key = %cache_key,
                    error = %err,
                    "request cache proxy-binding read failed; falling back to postgres"
                );
            },
        }
        let proxy_configs_by_id = self
            .load_admin_proxy_configs_cached()
            .await?
            .into_iter()
            .map(|proxy| (proxy.id.clone(), proxy))
            .collect::<BTreeMap<_, _>>();
        let binding = self
            .load_admin_proxy_binding_from_configs(provider_type, &proxy_configs_by_id)
            .await?;
        let lookup = crate::request_cache::CachedProxyBindingLookup {
            generation,
            binding: binding.clone(),
        };
        if let Err(err) = cache
            .set_json(&cache_key, &lookup, cache.proxy_binding_ttl(provider_type, scope))
            .await
        {
            tracing::warn!(
                provider = provider_type,
                key = %cache_key,
                error = %err,
                "request cache proxy-binding write failed"
            );
        }
        Ok(binding)
    }

    async fn cached_codex_rate_limit_status(&self) -> Option<CodexRateLimitStatus> {
        let guard = self.codex_status_cache.read().await;
        let cached = guard.as_ref()?;
        if cached.loaded_at.elapsed() > CODEX_STATUS_CACHE_TTL {
            return None;
        }
        Some(cached.snapshot.clone())
    }

    pub(super) async fn store_cached_codex_rate_limit_status(
        &self,
        snapshot: Option<CodexRateLimitStatus>,
    ) {
        let mut guard = self.codex_status_cache.write().await;
        *guard = snapshot.map(|snapshot| CachedCodexRateLimitStatus {
            snapshot,
            loaded_at: Instant::now(),
        });
    }

    pub(super) async fn load_authenticated_key_cached(
        &self,
        key_hash: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        let Some(cache) = self.request_cache.as_ref() else {
            return self.load_authenticated_key_by_hash(key_hash).await;
        };
        let cache_key = cache.auth_key(key_hash);
        match cache
            .get_json::<crate::request_cache::CachedAuthLookup>(&cache_key)
            .await
        {
            Ok(Some(lookup)) => return Ok(lookup.key.map(authenticated_key_from_cached)),
            Ok(None) => {},
            Err(err) => {
                tracing::warn!(
                    key = %cache_key,
                    error = %err,
                    "request cache auth read failed; falling back to postgres"
                );
            },
        }
        let key = self.load_authenticated_key_by_hash(key_hash).await?;
        let lookup = crate::request_cache::CachedAuthLookup {
            key: key
                .clone()
                .map(|value| cached_authenticated_key_from_value(&value)),
        };
        let ttl = if key.is_some() {
            cache.auth_ttl(key_hash)
        } else {
            cache.negative_auth_ttl(key_hash)
        };
        if let Err(err) = cache.set_json(&cache_key, &lookup, ttl).await {
            tracing::warn!(
                key = %cache_key,
                error = %err,
                "request cache auth write failed"
            );
        }
        Ok(key)
    }

    pub(super) async fn invalidate_authenticated_key_cache_by_ids(&self, key_ids: &[String]) {
        if key_ids.is_empty() {
            return;
        }
        let Some(cache) = self.request_cache.as_ref() else {
            return;
        };
        let key_hashes = match self.load_key_hashes_by_ids(key_ids).await {
            Ok(value) => value,
            Err(err) => {
                tracing::warn!(error = %err, "failed to load key hashes for auth-cache invalidation");
                return;
            },
        };
        let cache_keys = key_hashes
            .values()
            .map(|key_hash| cache.auth_key(key_hash))
            .collect::<Vec<_>>();
        let cache_key_refs = cache_keys.iter().map(String::as_str).collect::<Vec<_>>();
        if let Err(err) = cache.delete_many(cache_key_refs).await {
            tracing::warn!(error = %err, "failed to invalidate auth cache keys");
        }
    }

    pub(super) async fn invalidate_request_snapshot_cache(&self, provider: &str, key_id: &str) {
        let Some(cache) = self.request_cache.as_ref() else {
            return;
        };
        let cache_key = cache.request_snapshot_key(provider, key_id);
        if let Err(err) = cache.delete(&cache_key).await {
            tracing::warn!(
                provider,
                key = %cache_key,
                error = %err,
                "failed to invalidate request snapshot cache"
            );
        }
    }

    pub(super) async fn invalidate_account_cache(&self, provider: &str, account_name: &str) {
        let Some(cache) = self.request_cache.as_ref() else {
            return;
        };
        let scope = self.proxy_scope.cache_key_segment();
        let view_key = cache.account_view_key(provider, account_name, scope);
        let auth_key = cache.account_auth_key(provider, account_name);
        if let Err(err) = cache
            .delete_many([view_key.as_str(), auth_key.as_str()])
            .await
        {
            tracing::warn!(
                provider,
                account_name,
                error = %err,
                "failed to invalidate account cache entries"
            );
        }
    }

    pub(super) async fn write_through_kiro_account_status_cache(
        &self,
        update: &AdminKiroStatusCacheUpdate,
    ) {
        let Some(cache) = self.request_cache.as_ref() else {
            return;
        };
        let scope = self.proxy_scope.cache_key_segment();
        let cache_key =
            cache.account_view_key(core_store::PROVIDER_KIRO, &update.account_name, scope);
        let mut view = match cache
            .get_json::<crate::request_cache::CachedKiroAccountView>(&cache_key)
            .await
        {
            Ok(Some(view)) => view,
            Ok(None) => return,
            Err(err) => {
                tracing::warn!(
                    account_name = %update.account_name,
                    error = %err,
                    "request cache Kiro account status read failed during write-through"
                );
                return;
            },
        };
        apply_kiro_status_update_to_cached_view(&mut view, update);
        if let Err(err) = cache
            .set_json(
                &cache_key,
                &view,
                cache.account_view_ttl(core_store::PROVIDER_KIRO, &update.account_name, scope),
            )
            .await
        {
            tracing::warn!(
                account_name = %update.account_name,
                error = %err,
                "request cache Kiro account status write-through failed"
            );
        }
    }

    pub(super) async fn invalidate_codex_principal_cache(&self, principal_ids: &[String]) {
        if principal_ids.is_empty() {
            return;
        }
        let Some(cache) = self.request_cache.as_ref() else {
            return;
        };
        let mut cache_keys = principal_ids
            .iter()
            .map(String::as_str)
            .map(str::trim)
            .filter(|principal_id| !principal_id.is_empty())
            .map(|principal_id| cache.codex_principal_lookup_key(principal_id))
            .collect::<Vec<_>>();
        cache_keys.sort();
        cache_keys.dedup();
        if cache_keys.is_empty() {
            return;
        }
        let cache_key_refs = cache_keys.iter().map(String::as_str).collect::<Vec<_>>();
        if let Err(err) = cache.delete_many(cache_key_refs).await {
            tracing::warn!(error = %err, "failed to invalidate codex principal cache entries");
        }
    }

    pub(super) async fn invalidate_all_account_views_for_provider(&self, provider: &str) {
        let Some(cache) = self.request_cache.as_ref() else {
            return;
        };
        let account_names = match provider {
            core_store::PROVIDER_CODEX => match self.list_codex_route_candidate_rows().await {
                Ok(rows) => rows
                    .into_iter()
                    .map(|row| row.account_name)
                    .collect::<Vec<_>>(),
                Err(err) => {
                    tracing::warn!(provider, error = %err, "failed to list codex accounts for cache invalidation");
                    return;
                },
            },
            core_store::PROVIDER_KIRO => match self.list_kiro_route_candidate_rows().await {
                Ok(rows) => rows
                    .into_iter()
                    .map(|row| row.account_name)
                    .collect::<Vec<_>>(),
                Err(err) => {
                    tracing::warn!(provider, error = %err, "failed to list kiro accounts for cache invalidation");
                    return;
                },
            },
            _ => return,
        };
        if account_names.is_empty() {
            return;
        }
        let scope = self.proxy_scope.cache_key_segment();
        let view_keys = account_names
            .iter()
            .map(|name| cache.account_view_key(provider, name, scope))
            .collect::<Vec<_>>();
        let view_key_refs = view_keys.iter().map(String::as_str).collect::<Vec<_>>();
        if let Err(err) = cache.delete_many(view_key_refs).await {
            tracing::warn!(provider, error = %err, "failed to invalidate provider account view cache");
        }
    }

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
            .read_codex_request_snapshot_if_current(key_id, generation)
            .await?
        {
            return Ok(Some(snapshot));
        }
        match self
            .rebuilds
            .codex_snapshots
            .clone()
            .run(format!("codex-snap:{key_id}:{generation}"), || async {
                self.rebuild_and_store_codex_request_snapshot(key_id, generation)
                    .await
            })
            .await
        {
            Ok(coalesced) => Ok(coalesced.value),
            Err(err) => {
                self.fallback_codex_request_snapshot(key_id, generation, timing, err)
                    .await
            },
        }
    }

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
            .read_kiro_request_snapshot_if_current(key_id, generation)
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
                self.rebuild_and_store_kiro_request_snapshot(key_id, generation)
                    .await
            })
            .await
        {
            Ok(coalesced) => {
                let coalesce_elapsed = elapsed_ms(coalesce_started);
                if coalesced.joined {
                    timing.snapshot_coalesced = true;
                    timing.snapshot_coalesce_wait_ms = coalesce_elapsed;
                } else {
                    timing.snapshot_rebuild_ms = coalesce_elapsed;
                }
                timing.snapshot_cache_hit = false;
                timing.snapshot_ms = timing
                    .snapshot_cache_get_ms
                    .saturating_add(timing.snapshot_rebuild_ms)
                    .saturating_add(timing.snapshot_cache_set_ms)
                    .saturating_add(timing.snapshot_coalesce_wait_ms);
                Ok(coalesced.value)
            },
            Err(err) => {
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
        let Some(bundle) = self.load_key_bundle_by_id(key_id).await? else {
            return Ok(None);
        };
        if bundle.key.provider_type != core_store::PROVIDER_CODEX {
            return Ok(None);
        }
        let runtime_config = self
            .load_runtime_config_record_cached()
            .await?
            .unwrap_or_default();
        let records = self.list_codex_route_candidate_rows().await?;
        let selected_account_names = self
            .resolve_route_account_names(
                core_store::PROVIDER_CODEX,
                &bundle.route,
                records
                    .iter()
                    .filter(|record| record.status == core_store::KEY_STATUS_ACTIVE)
                    .map(|record| record.account_name.clone())
                    .collect(),
            )
            .await?;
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
            route_strategy: bundle
                .route
                .route_strategy
                .clone()
                .unwrap_or_else(|| "auto".to_string()),
            account_group_id_at_event: bundle.route.account_group_id.clone(),
            selected_account_names,
            use_all_active_accounts: false,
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
        let Some(bundle) = self.load_key_bundle_by_id(key_id).await? else {
            return Ok(None);
        };
        if bundle.key.provider_type != core_store::PROVIDER_KIRO {
            return Ok(None);
        }
        let runtime_config = self
            .load_runtime_config_record_cached()
            .await?
            .unwrap_or_default();
        let records = self.list_kiro_route_candidate_rows().await?;
        let selected_account_names = self
            .resolve_route_account_names(
                core_store::PROVIDER_KIRO,
                &bundle.route,
                records
                    .iter()
                    .filter(|record| record.status == core_store::KEY_STATUS_ACTIVE)
                    .map(|record| record.account_name.clone())
                    .collect(),
            )
            .await?;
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
            route_strategy: bundle
                .route
                .route_strategy
                .clone()
                .unwrap_or_else(|| "auto".to_string()),
            account_group_id_at_event: bundle.route.account_group_id.clone(),
            selected_account_names,
            use_all_active_accounts: false,
            preferred_pool_strategy: bundle.route.preferred_pool_strategy.clone(),
            anthropic_upstream_pool_mode: core_store::canonical_anthropic_upstream_pool_mode(Some(
                &bundle.route.kiro_anthropic_upstream_pool_mode,
            )),
            model_group_preferred_account_names,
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
            context_usage_min_request_tokens: runtime_config
                .kiro_context_usage_min_request_tokens
                .max(0) as u64,
            compact_trigger_tokens: runtime_config.kiro_compact_trigger_tokens.max(0) as u64,
            upstream_headers_timeout_ms: runtime_config.kiro_upstream_headers_timeout_ms.max(0)
                as u64,
            stream_idle_timeout_ms: runtime_config.kiro_stream_idle_timeout_ms.max(0) as u64,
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
            status_refresh_interval_seconds: runtime_config
                .kiro_status_refresh_max_interval_seconds
                .max(0) as u64,
        }))
    }

    pub(super) async fn load_codex_account_views_cached(
        &self,
        account_names: &[String],
        timing: &mut CodexRouteResolveTiming,
    ) -> anyhow::Result<BTreeMap<String, crate::request_cache::CachedCodexAccountView>> {
        if account_names.is_empty() {
            return Ok(BTreeMap::new());
        }
        if self.request_cache.is_none() {
            let proxy_context = self
                .load_provider_proxy_resolution_context(core_store::PROVIDER_CODEX)
                .await?;
            return self
                .list_codex_route_candidate_rows_by_names(account_names)
                .await?
                .into_iter()
                .map(|row| {
                    let settings = decode_codex_account_settings(&row.settings_json)?;
                    let proxy = resolve_provider_proxy_config_from_context(
                        &settings.proxy_mode,
                        settings.proxy_config_id.as_deref(),
                        &proxy_context,
                    )?;
                    Ok((row.account_name.clone(), crate::request_cache::CachedCodexAccountView {
                        account_name: row.account_name,
                        installation_id: row.installation_id,
                        account_id: row.account_id,
                        generation: 0,
                        status: row.status,
                        map_gpt53_codex_to_spark: settings.map_gpt53_codex_to_spark,
                        auth_refresh_enabled: settings.auth_refresh_enabled,
                        route_weight_tier: settings.route_weight_tier,
                        request_max_concurrency: settings.request_max_concurrency,
                        request_min_start_interval_ms: settings.request_min_start_interval_ms,
                        request_rpm_limit: settings.request_rpm_limit,
                        codex_image_generation_enabled: settings.codex_image_generation_enabled,
                        codex_image_generation_max_concurrency: settings
                            .codex_image_generation_max_concurrency,
                        last_refresh_at_ms: row.last_refresh_at_ms,
                        last_error: row.last_error,
                        access_token: row.access_token,
                        proxy: cached_proxy_from_option(proxy),
                    }))
                })
                .collect();
        }

        let generation = self
            .current_dispatch_generation(core_store::PROVIDER_CODEX)
            .await;
        let scope = self.proxy_scope.cache_key_segment();
        let (mut views_by_name, missing) = {
            let cache = self
                .request_cache
                .as_ref()
                .context("request cache missing during codex account view load")?;
            let cache_keys = account_names
                .iter()
                .map(|name| cache.account_view_key(core_store::PROVIDER_CODEX, name, scope))
                .collect::<Vec<_>>();
            let cached_values = match cache
                .mget_json::<crate::request_cache::CachedCodexAccountView>(&cache_keys)
                .await
            {
                Ok(values) => values,
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "request cache codex account view batch read failed"
                    );
                    vec![None; account_names.len()]
                },
            };
            let mut views_by_name = BTreeMap::new();
            let mut missing = Vec::new();
            for (account_name, cached) in account_names.iter().cloned().zip(cached_values) {
                if let Some(view) = cached.filter(|view| view.generation == generation) {
                    views_by_name.insert(account_name, view);
                } else {
                    missing.push(account_name);
                }
            }
            (views_by_name, missing)
        };
        if missing.is_empty() {
            return Ok(views_by_name);
        }
        let fill_all = missing.len() >= ACCOUNT_VIEW_STAMPEDE_FILL_ALL_THRESHOLD;
        match self
            .rebuilds
            .codex_account_views
            .clone()
            .run(
                account_view_coalesce_key(
                    core_store::PROVIDER_CODEX,
                    scope,
                    generation,
                    &missing,
                    fill_all,
                ),
                || async {
                    self.rebuild_and_store_codex_account_views(
                        generation,
                        scope,
                        if fill_all { None } else { Some(missing.as_slice()) },
                    )
                    .await
                },
            )
            .await
        {
            Ok(filled) => {
                merge_cached_views(&mut views_by_name, &filled.value.views, &missing);
            },
            Err(err) => {
                return self
                    .load_codex_schedulable_account_views_fallback(
                        Some(missing.as_slice()),
                        timing,
                        err.account_view_reason(),
                    )
                    .await;
            },
        }
        let still_missing = missing
            .iter()
            .filter(|name| !views_by_name.contains_key(*name))
            .cloned()
            .collect::<Vec<_>>();
        if !still_missing.is_empty() {
            let remainder = self
                .load_codex_schedulable_account_views_fallback(
                    Some(still_missing.as_slice()),
                    timing,
                    "account_view_incomplete",
                )
                .await?;
            merge_cached_views(&mut views_by_name, &remainder, &still_missing);
        }
        Ok(views_by_name)
    }

    pub(super) async fn find_codex_account_name_by_principal_id_cached(
        &self,
        principal_id: &str,
    ) -> anyhow::Result<Option<String>> {
        let principal_id = principal_id.trim();
        if principal_id.is_empty() {
            return Ok(None);
        }
        let Some(cache) = self.request_cache.as_ref() else {
            return self
                .find_codex_account_name_by_principal_id_uncached(principal_id)
                .await;
        };
        let generation = self
            .current_dispatch_generation(core_store::PROVIDER_CODEX)
            .await;
        let cache_key = cache.codex_principal_lookup_key(principal_id);
        match cache
            .get_json::<crate::request_cache::CachedCodexPrincipalLookup>(&cache_key)
            .await
        {
            Ok(Some(lookup)) if lookup.generation == generation => return Ok(lookup.account_name),
            Ok(Some(_)) => {},
            Ok(None) => {},
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "request cache codex principal read failed; falling back to postgres"
                );
            },
        }

        let account_name = self
            .find_codex_account_name_by_principal_id_uncached(principal_id)
            .await?;
        let lookup = crate::request_cache::CachedCodexPrincipalLookup {
            generation,
            account_name: account_name.clone(),
        };
        if let Err(err) = cache
            .set_json(&cache_key, &lookup, cache.codex_principal_lookup_ttl(principal_id))
            .await
        {
            tracing::warn!(
                key = %cache_key,
                error = %err,
                "request cache codex principal write failed"
            );
        }
        Ok(account_name)
    }

    pub(super) async fn load_kiro_account_views_cached(
        &self,
        account_names: &[String],
        timing: &mut KiroRouteResolveTiming,
    ) -> anyhow::Result<BTreeMap<String, crate::request_cache::CachedKiroAccountView>> {
        timing.account_view_selected_count = account_names.len() as u64;
        if account_names.is_empty() {
            return Ok(BTreeMap::new());
        }
        if self.request_cache.is_none() {
            let postgres_started = Instant::now();
            let proxy_context = self
                .load_provider_proxy_resolution_context(core_store::PROVIDER_KIRO)
                .await?;
            let status_by_account = self
                .list_kiro_cached_status_parts_rows_by_names(account_names)
                .await?;
            let views = self
                .list_kiro_route_candidate_rows_by_names(account_names)
                .await?
                .into_iter()
                .map(|row| {
                    build_cached_kiro_account_view(
                        &row,
                        status_by_account.get(&row.account_name).cloned(),
                        &proxy_context,
                        0,
                    )
                })
                .map(|result| result.map(|view| (view.account_name.clone(), view)))
                .collect::<anyhow::Result<BTreeMap<_, _>>>()?;
            timing.account_view_postgres_ms = elapsed_ms(postgres_started);
            timing.account_view_missing_count = account_names.len() as u64;
            timing.account_view_loaded_count = views.len() as u64;
            timing.account_views_ms = timing.account_view_postgres_ms;
            return Ok(views);
        }

        let generation_started = Instant::now();
        let generation = self
            .current_dispatch_generation(core_store::PROVIDER_KIRO)
            .await;
        timing.account_view_generation_ms = elapsed_ms(generation_started);
        timing.generation_ms = timing
            .generation_ms
            .saturating_add(timing.account_view_generation_ms);
        let scope = self.proxy_scope.cache_key_segment();
        let mget_started = Instant::now();
        let (mut views_by_name, missing) = {
            let cache = self
                .request_cache
                .as_ref()
                .context("request cache missing during kiro account view load")?;
            let cache_keys = account_names
                .iter()
                .map(|name| cache.account_view_key(core_store::PROVIDER_KIRO, name, scope))
                .collect::<Vec<_>>();
            let cached_values = match cache
                .mget_json::<crate::request_cache::CachedKiroAccountView>(&cache_keys)
                .await
            {
                Ok(values) => values,
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "request cache kiro account view batch read failed"
                    );
                    vec![None; account_names.len()]
                },
            };
            let mut views_by_name = BTreeMap::new();
            let mut missing = Vec::new();
            for (account_name, cached) in account_names.iter().cloned().zip(cached_values) {
                if let Some(view) = cached.filter(|view| view.generation == generation) {
                    views_by_name.insert(account_name, view);
                } else {
                    missing.push(account_name);
                }
            }
            (views_by_name, missing)
        };
        timing.account_view_mget_ms = elapsed_ms(mget_started);
        timing.account_view_missing_count = missing.len() as u64;
        if missing.is_empty() {
            timing.account_view_loaded_count = views_by_name.len() as u64;
            timing.account_views_ms = timing
                .account_view_generation_ms
                .saturating_add(timing.account_view_mget_ms);
            return Ok(views_by_name);
        }
        let fill_all = missing.len() >= ACCOUNT_VIEW_STAMPEDE_FILL_ALL_THRESHOLD;
        timing.account_view_fill_all = fill_all;
        let coalesce_started = Instant::now();
        match self
            .rebuilds
            .kiro_account_views
            .clone()
            .run(
                account_view_coalesce_key(
                    core_store::PROVIDER_KIRO,
                    scope,
                    generation,
                    &missing,
                    fill_all,
                ),
                || async {
                    self.rebuild_and_store_kiro_account_views(
                        generation,
                        scope,
                        if fill_all { None } else { Some(missing.as_slice()) },
                    )
                    .await
                },
            )
            .await
        {
            Ok(filled) => {
                apply_account_view_fill_timing(timing, &filled, elapsed_ms(coalesce_started));
                merge_cached_views(&mut views_by_name, &filled.value.views, &missing);
            },
            Err(err) => {
                return self
                    .load_kiro_schedulable_account_views_fallback(
                        Some(missing.as_slice()),
                        timing,
                        err.account_view_reason(),
                    )
                    .await;
            },
        }
        let still_missing = missing
            .iter()
            .filter(|name| !views_by_name.contains_key(*name))
            .cloned()
            .collect::<Vec<_>>();
        if !still_missing.is_empty() {
            let remainder = self
                .load_kiro_schedulable_account_views_fallback(
                    Some(still_missing.as_slice()),
                    timing,
                    "account_view_incomplete",
                )
                .await?;
            merge_cached_views(&mut views_by_name, &remainder, &still_missing);
        }
        timing.account_view_loaded_count = views_by_name.len() as u64;
        timing.account_views_ms = timing
            .account_view_generation_ms
            .saturating_add(timing.account_view_mget_ms)
            .saturating_add(timing.account_view_postgres_ms)
            .saturating_add(timing.account_view_cache_write_ms)
            .saturating_add(timing.account_view_coalesce_wait_ms)
            .saturating_add(timing.route_fallback_ms);
        Ok(views_by_name)
    }

    pub(super) async fn load_codex_account_auth_cached(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<crate::request_cache::CachedAccountAuth>> {
        let Some(cache) = self.request_cache.as_ref() else {
            return Ok(self
                .get_codex_account_row(account_name)
                .await?
                .map(|record| crate::request_cache::CachedAccountAuth {
                    auth_json: record.auth_json,
                }));
        };
        let cache_key = cache.account_auth_key(core_store::PROVIDER_CODEX, account_name);
        match cache
            .get_json::<crate::request_cache::CachedAccountAuth>(&cache_key)
            .await
        {
            Ok(Some(value)) => return Ok(Some(value)),
            Ok(None) => {},
            Err(err) => {
                tracing::warn!(
                    key = %cache_key,
                    error = %err,
                    "request cache codex auth read failed; falling back to postgres"
                );
            },
        }
        let auth = self
            .get_codex_account_row(account_name)
            .await?
            .map(|record| crate::request_cache::CachedAccountAuth {
                auth_json: record.auth_json,
            });
        if let Some(auth_ref) = auth.as_ref() {
            if let Err(err) = cache
                .set_json(
                    &cache_key,
                    auth_ref,
                    cache.account_auth_ttl(core_store::PROVIDER_CODEX, account_name),
                )
                .await
            {
                tracing::warn!(
                    key = %cache_key,
                    error = %err,
                    "request cache codex auth write failed"
                );
            }
        }
        Ok(auth)
    }

    pub(super) async fn load_kiro_account_auth_cached(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<crate::request_cache::CachedAccountAuth>> {
        let Some(cache) = self.request_cache.as_ref() else {
            return Ok(self
                .get_kiro_account_row(account_name)
                .await?
                .map(|record| crate::request_cache::CachedAccountAuth {
                    auth_json: record.auth_json,
                }));
        };
        let cache_key = cache.account_auth_key(core_store::PROVIDER_KIRO, account_name);
        match cache
            .get_json::<crate::request_cache::CachedAccountAuth>(&cache_key)
            .await
        {
            Ok(Some(value)) => return Ok(Some(value)),
            Ok(None) => {},
            Err(err) => {
                tracing::warn!(
                    key = %cache_key,
                    error = %err,
                    "request cache kiro auth read failed; falling back to postgres"
                );
            },
        }
        let auth = self
            .get_kiro_account_row(account_name)
            .await?
            .map(|record| crate::request_cache::CachedAccountAuth {
                auth_json: record.auth_json,
            });
        if let Some(auth_ref) = auth.as_ref() {
            if let Err(err) = cache
                .set_json(
                    &cache_key,
                    auth_ref,
                    cache.account_auth_ttl(core_store::PROVIDER_KIRO, account_name),
                )
                .await
            {
                tracing::warn!(
                    key = %cache_key,
                    error = %err,
                    "request cache kiro auth write failed"
                );
            }
        }
        Ok(auth)
    }

    pub(super) async fn load_codex_rate_limit_status_cached(
        &self,
    ) -> anyhow::Result<Option<CodexRateLimitStatus>> {
        if let Some(snapshot) = self.cached_codex_rate_limit_status().await {
            return Ok(Some(snapshot));
        }
        if let Some(cache) = self.request_cache.as_ref() {
            let cache_key = cache.codex_status_key();
            match cache
                .get_json::<crate::request_cache::CachedCodexStatusLookup>(&cache_key)
                .await
            {
                Ok(Some(lookup)) => {
                    self.store_cached_codex_rate_limit_status(lookup.snapshot.clone())
                        .await;
                    return Ok(lookup.snapshot);
                },
                Ok(None) => {},
                Err(err) => {
                    tracing::warn!(
                        key = %cache_key,
                        error = %err,
                        "request cache codex status read failed; falling back to postgres"
                    );
                },
            }
        }
        let snapshot = self.load_codex_rate_limit_status_row().await?;
        if let Some(cache) = self.request_cache.as_ref() {
            let cache_key = cache.codex_status_key();
            let lookup = crate::request_cache::CachedCodexStatusLookup {
                snapshot: snapshot.clone(),
            };
            if let Err(err) = cache
                .set_json(&cache_key, &lookup, cache.codex_status_ttl())
                .await
            {
                tracing::warn!(
                    key = %cache_key,
                    error = %err,
                    "request cache codex status write failed"
                );
            }
        }
        self.store_cached_codex_rate_limit_status(snapshot.clone())
            .await;
        Ok(snapshot)
    }

    async fn read_codex_request_snapshot_if_current(
        &self,
        key_id: &str,
        generation: i64,
    ) -> anyhow::Result<Option<crate::request_cache::CachedCodexRequestSnapshot>> {
        let cache = self
            .request_cache
            .as_ref()
            .context("request cache missing during codex snapshot read")?;
        let cache_key = cache.request_snapshot_key(core_store::PROVIDER_CODEX, key_id);
        match cache
            .get_json::<crate::request_cache::CachedCodexRequestSnapshot>(&cache_key)
            .await
        {
            Ok(Some(snapshot)) if snapshot.generation == generation => Ok(Some(snapshot)),
            Ok(_) => Ok(None),
            Err(err) => {
                tracing::warn!(
                    key = %cache_key,
                    error = %err,
                    "request cache codex snapshot read failed; rebuilding from postgres"
                );
                Ok(None)
            },
        }
    }

    async fn read_kiro_request_snapshot_if_current(
        &self,
        key_id: &str,
        generation: i64,
    ) -> anyhow::Result<Option<crate::request_cache::CachedKiroRequestSnapshot>> {
        let cache = self
            .request_cache
            .as_ref()
            .context("request cache missing during kiro snapshot read")?;
        let cache_key = cache.request_snapshot_key(core_store::PROVIDER_KIRO, key_id);
        match cache
            .get_json::<crate::request_cache::CachedKiroRequestSnapshot>(&cache_key)
            .await
        {
            Ok(Some(snapshot)) if snapshot.generation == generation => Ok(Some(snapshot)),
            Ok(_) => Ok(None),
            Err(err) => {
                tracing::warn!(
                    key = %cache_key,
                    error = %err,
                    "request cache kiro snapshot read failed; rebuilding from postgres"
                );
                Ok(None)
            },
        }
    }

    async fn rebuild_and_store_codex_request_snapshot(
        &self,
        key_id: &str,
        generation: i64,
    ) -> anyhow::Result<Option<crate::request_cache::CachedCodexRequestSnapshot>> {
        let cache = self
            .request_cache
            .as_ref()
            .context("request cache missing during codex snapshot rebuild")?;
        let cache_key = cache.request_snapshot_key(core_store::PROVIDER_CODEX, key_id);
        match cache
            .get_json::<crate::request_cache::CachedCodexRequestSnapshot>(&cache_key)
            .await
        {
            Ok(Some(snapshot)) if snapshot.generation == generation => return Ok(Some(snapshot)),
            Ok(_) => {},
            Err(err) => {
                tracing::warn!(
                    key = %cache_key,
                    error = %err,
                    "request cache codex snapshot re-read failed; rebuilding from postgres"
                );
            },
        }
        let snapshot = self
            .build_codex_request_snapshot(key_id, generation)
            .await?;
        if let Some(snapshot_ref) = snapshot.as_ref() {
            if let Err(err) = cache
                .set_json(
                    &cache_key,
                    snapshot_ref,
                    cache.request_snapshot_ttl(core_store::PROVIDER_CODEX, key_id),
                )
                .await
            {
                tracing::warn!(
                    key = %cache_key,
                    error = %err,
                    "request cache codex snapshot write failed"
                );
            }
        }
        Ok(snapshot)
    }

    async fn rebuild_and_store_kiro_request_snapshot(
        &self,
        key_id: &str,
        generation: i64,
    ) -> anyhow::Result<Option<crate::request_cache::CachedKiroRequestSnapshot>> {
        let cache = self
            .request_cache
            .as_ref()
            .context("request cache missing during kiro snapshot rebuild")?;
        let cache_key = cache.request_snapshot_key(core_store::PROVIDER_KIRO, key_id);
        match cache
            .get_json::<crate::request_cache::CachedKiroRequestSnapshot>(&cache_key)
            .await
        {
            Ok(Some(snapshot)) if snapshot.generation == generation => return Ok(Some(snapshot)),
            Ok(_) => {},
            Err(err) => {
                tracing::warn!(
                    key = %cache_key,
                    error = %err,
                    "request cache kiro snapshot re-read failed; rebuilding from postgres"
                );
            },
        }
        let snapshot = self.build_kiro_request_snapshot(key_id, generation).await?;
        if let Some(snapshot_ref) = snapshot.as_ref() {
            if let Err(err) = cache
                .set_json(
                    &cache_key,
                    snapshot_ref,
                    cache.request_snapshot_ttl(core_store::PROVIDER_KIRO, key_id),
                )
                .await
            {
                tracing::warn!(
                    key = %cache_key,
                    error = %err,
                    "request cache kiro snapshot write failed"
                );
            }
        }
        Ok(snapshot)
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
        let Some(bundle) = self.load_key_bundle_by_id(key_id).await? else {
            timing.route_fallback_ms = elapsed_ms(started);
            return Ok(None);
        };
        if bundle.key.provider_type != core_store::PROVIDER_CODEX {
            timing.route_fallback_ms = elapsed_ms(started);
            return Ok(None);
        }
        let scoped_names = self
            .resolve_route_account_names(core_store::PROVIDER_CODEX, &bundle.route, Vec::new())
            .await?;
        let filter = if scoped_names.is_empty() { None } else { Some(scoped_names.as_slice()) };
        let selected_account_names = self
            .list_codex_schedulable_route_candidate_rows(filter, ROUTE_FALLBACK_ACCOUNT_LIMIT)
            .await?
            .into_iter()
            .map(|row| row.account_name)
            .collect::<Vec<_>>();
        timing.route_fallback_account_count = selected_account_names.len() as u64;
        let runtime_config = self
            .load_runtime_config_record_cached()
            .await?
            .unwrap_or_default();
        let snapshot = self.codex_request_snapshot_from_bundle(
            bundle,
            runtime_config,
            generation,
            selected_account_names,
        );
        timing.route_fallback_ms = elapsed_ms(started);
        Ok(Some(snapshot))
    }

    async fn load_codex_schedulable_account_views_fallback(
        &self,
        account_names: Option<&[String]>,
        timing: &mut CodexRouteResolveTiming,
        reason: &str,
    ) -> anyhow::Result<BTreeMap<String, crate::request_cache::CachedCodexAccountView>> {
        let started = Instant::now();
        timing.route_fallback = true;
        timing.route_fallback_reason = reason.to_string();
        let rows = self
            .list_codex_schedulable_route_candidate_rows(
                account_names,
                ROUTE_FALLBACK_ACCOUNT_LIMIT,
            )
            .await?;
        let proxy_context = self
            .load_provider_proxy_resolution_context(core_store::PROVIDER_CODEX)
            .await?;
        let mut views = BTreeMap::new();
        for row in rows {
            let view = cached_codex_account_view_from_row(&row, 0, &proxy_context)?;
            views.insert(view.account_name.clone(), view);
        }
        timing.route_fallback_account_count = views.len() as u64;
        timing.route_fallback_ms = elapsed_ms(started);
        Ok(views)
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
        let Some(bundle) = self.load_key_bundle_by_id(key_id).await? else {
            timing.route_fallback_ms = elapsed_ms(started);
            return Ok(None);
        };
        if bundle.key.provider_type != core_store::PROVIDER_KIRO {
            timing.route_fallback_ms = elapsed_ms(started);
            return Ok(None);
        }
        let scoped_names = self
            .resolve_route_account_names(core_store::PROVIDER_KIRO, &bundle.route, Vec::new())
            .await?;
        let filter = if scoped_names.is_empty() { None } else { Some(scoped_names.as_slice()) };
        let selected_account_names = self
            .list_kiro_schedulable_route_candidate_rows(filter, ROUTE_FALLBACK_ACCOUNT_LIMIT)
            .await?
            .into_iter()
            .map(|row| row.account_name)
            .collect::<Vec<_>>();
        timing.route_fallback_account_count = selected_account_names.len() as u64;
        let runtime_config = self
            .load_runtime_config_record_cached()
            .await?
            .unwrap_or_default();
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
        timing.snapshot_ms = timing
            .snapshot_cache_get_ms
            .saturating_add(timing.route_fallback_ms);
        Ok(snapshot)
    }

    async fn load_kiro_schedulable_account_views_fallback(
        &self,
        account_names: Option<&[String]>,
        timing: &mut KiroRouteResolveTiming,
        reason: &str,
    ) -> anyhow::Result<BTreeMap<String, crate::request_cache::CachedKiroAccountView>> {
        let started = Instant::now();
        timing.route_fallback = true;
        timing.route_fallback_reason = reason.to_string();
        let rows = self
            .list_kiro_schedulable_route_candidate_rows(account_names, ROUTE_FALLBACK_ACCOUNT_LIMIT)
            .await?;
        let names = rows
            .iter()
            .map(|row| row.account_name.clone())
            .collect::<Vec<_>>();
        let proxy_context = self
            .load_provider_proxy_resolution_context(core_store::PROVIDER_KIRO)
            .await?;
        let status_by_account = self
            .list_kiro_cached_status_parts_rows_by_names(&names)
            .await?;
        let mut views = BTreeMap::new();
        for row in rows {
            let view = build_cached_kiro_account_view(
                &row,
                status_by_account.get(&row.account_name).cloned(),
                &proxy_context,
                0,
            )?;
            views.insert(view.account_name.clone(), view);
        }
        timing.route_fallback_account_count = views.len() as u64;
        timing.route_fallback_ms = elapsed_ms(started);
        timing.account_view_loaded_count = views.len() as u64;
        timing.account_views_ms = timing
            .account_view_generation_ms
            .saturating_add(timing.account_view_mget_ms)
            .saturating_add(timing.route_fallback_ms);
        Ok(views)
    }

    async fn rebuild_and_store_kiro_account_views(
        &self,
        generation: i64,
        scope: &str,
        account_names: Option<&[String]>,
    ) -> anyhow::Result<CachedAccountViewFill<crate::request_cache::CachedKiroAccountView>> {
        let cache = self
            .request_cache
            .as_ref()
            .context("request cache missing during kiro account view rebuild")?;
        let postgres_started = Instant::now();
        let proxy_context = self
            .load_provider_proxy_resolution_context(core_store::PROVIDER_KIRO)
            .await?;
        let (rows, status_by_account) = match account_names {
            Some(names) => (
                self.list_kiro_route_candidate_rows_by_names(names).await?,
                self.list_kiro_cached_status_parts_rows_by_names(names)
                    .await?,
            ),
            None => (
                self.list_kiro_route_candidate_rows().await?,
                self.list_kiro_cached_status_parts_rows().await?,
            ),
        };
        let mut views = BTreeMap::new();
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let view = build_cached_kiro_account_view(
                &row,
                status_by_account.get(&row.account_name).cloned(),
                &proxy_context,
                generation,
            )?;
            let cache_key =
                cache.account_view_key(core_store::PROVIDER_KIRO, &view.account_name, scope);
            let ttl = cache.account_view_ttl(core_store::PROVIDER_KIRO, &view.account_name, scope);
            entries.push((cache_key, view.clone(), ttl));
            views.insert(view.account_name.clone(), view);
        }
        let postgres_ms = elapsed_ms(postgres_started);
        let write_started = Instant::now();
        if let Err(err) = cache.set_json_many(&entries).await {
            tracing::warn!(
                error = %err,
                count = entries.len(),
                "request cache kiro account view batch write failed"
            );
        }
        Ok(CachedAccountViewFill {
            views: Arc::new(views),
            postgres_ms,
            write_ms: elapsed_ms(write_started),
        })
    }

    async fn rebuild_and_store_codex_account_views(
        &self,
        generation: i64,
        scope: &str,
        account_names: Option<&[String]>,
    ) -> anyhow::Result<CachedAccountViewFill<crate::request_cache::CachedCodexAccountView>> {
        let cache = self
            .request_cache
            .as_ref()
            .context("request cache missing during codex account view rebuild")?;
        let postgres_started = Instant::now();
        let proxy_context = self
            .load_provider_proxy_resolution_context(core_store::PROVIDER_CODEX)
            .await?;
        let rows = match account_names {
            Some(names) => self.list_codex_route_candidate_rows_by_names(names).await?,
            None => self.list_codex_route_candidate_rows().await?,
        };
        let mut views = BTreeMap::new();
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let view = cached_codex_account_view_from_row(&row, generation, &proxy_context)?;
            let cache_key =
                cache.account_view_key(core_store::PROVIDER_CODEX, &view.account_name, scope);
            let ttl = cache.account_view_ttl(core_store::PROVIDER_CODEX, &view.account_name, scope);
            entries.push((cache_key, view.clone(), ttl));
            views.insert(view.account_name.clone(), view);
        }
        let postgres_ms = elapsed_ms(postgres_started);
        let write_started = Instant::now();
        if let Err(err) = cache.set_json_many(&entries).await {
            tracing::warn!(
                error = %err,
                count = entries.len(),
                "request cache codex account view batch write failed"
            );
        }
        Ok(CachedAccountViewFill {
            views: Arc::new(views),
            postgres_ms,
            write_ms: elapsed_ms(write_started),
        })
    }
}

fn elapsed_ms(started: Instant) -> i64 {
    started.elapsed().as_millis().min(i64::MAX as u128) as i64
}

fn account_view_coalesce_key(
    provider: &str,
    scope: &str,
    generation: i64,
    missing: &[String],
    fill_all: bool,
) -> String {
    if fill_all {
        return format!("{provider}:acct-fill:{scope}:{generation}:all");
    }
    let mut names = missing.to_vec();
    names.sort();
    names.dedup();
    let mut hasher = Sha256::new();
    for name in &names {
        hasher.update(name.as_bytes());
        hasher.update([0xff]);
    }
    format!("{provider}:acct-fill:{scope}:{generation}:{:x}", hasher.finalize())
}

fn merge_cached_views<V: Clone>(
    views_by_name: &mut BTreeMap<String, V>,
    filled: &BTreeMap<String, V>,
    wanted: &[String],
) {
    for name in wanted {
        if views_by_name.contains_key(name) {
            continue;
        }
        if let Some(view) = filled.get(name) {
            views_by_name.insert(name.clone(), view.clone());
        }
    }
}

fn apply_account_view_fill_timing<V>(
    timing: &mut KiroRouteResolveTiming,
    filled: &Coalesced<CachedAccountViewFill<V>>,
    elapsed_ms_total: i64,
) {
    if filled.joined {
        timing.account_view_coalesced = true;
        timing.account_view_coalesce_wait_ms = timing
            .account_view_coalesce_wait_ms
            .saturating_add(elapsed_ms_total);
    } else {
        timing.account_view_postgres_ms = timing
            .account_view_postgres_ms
            .saturating_add(filled.value.postgres_ms);
        timing.account_view_cache_write_ms = timing
            .account_view_cache_write_ms
            .saturating_add(filled.value.write_ms);
    }
}

fn cached_codex_account_view_from_row(
    row: &CodexRouteCandidateRow,
    generation: i64,
    proxy_context: &ProviderProxyResolutionContext,
) -> anyhow::Result<crate::request_cache::CachedCodexAccountView> {
    let settings = decode_codex_account_settings(&row.settings_json)?;
    let proxy = resolve_provider_proxy_config_from_context(
        &settings.proxy_mode,
        settings.proxy_config_id.as_deref(),
        proxy_context,
    )?;
    Ok(crate::request_cache::CachedCodexAccountView {
        account_name: row.account_name.clone(),
        installation_id: row.installation_id.clone(),
        account_id: row.account_id.clone(),
        generation,
        status: row.status.clone(),
        map_gpt53_codex_to_spark: settings.map_gpt53_codex_to_spark,
        auth_refresh_enabled: settings.auth_refresh_enabled,
        route_weight_tier: settings.route_weight_tier.clone(),
        request_max_concurrency: settings.request_max_concurrency,
        request_min_start_interval_ms: settings.request_min_start_interval_ms,
        request_rpm_limit: settings.request_rpm_limit,
        codex_image_generation_enabled: settings.codex_image_generation_enabled,
        codex_image_generation_max_concurrency: settings.codex_image_generation_max_concurrency,
        last_refresh_at_ms: row.last_refresh_at_ms,
        last_error: row.last_error.clone(),
        access_token: row.access_token.clone(),
        proxy: cached_proxy_from_option(proxy),
    })
}

fn apply_kiro_status_update_to_cached_view(
    view: &mut crate::request_cache::CachedKiroAccountView,
    update: &AdminKiroStatusCacheUpdate,
) {
    if let Some(routing_identity) = update
        .balance
        .as_ref()
        .and_then(|balance| balance.user_id.as_ref())
        .filter(|user_id| !user_id.trim().is_empty())
    {
        view.routing_identity = routing_identity.clone();
    }
    view.cached_balance = update.balance.clone();
    view.cached_cache = Some(update.cache.clone());
}

#[cfg(test)]
mod tests {
    use llm_access_core::store::{
        AdminKiroBalanceView, AdminKiroCacheView, AdminKiroStatusCacheUpdate,
    };

    use super::{account_view_coalesce_key, apply_kiro_status_update_to_cached_view};
    use crate::request_cache::CachedKiroAccountView;

    #[test]
    fn account_view_coalesce_key_uses_generation_for_fill_all() {
        assert_eq!(
            account_view_coalesce_key("kiro", "core", 9, &["b".to_string(), "a".to_string()], true),
            "kiro:acct-fill:core:9:all"
        );
    }

    #[test]
    fn account_view_coalesce_key_is_stable_for_unsorted_names() {
        let left = account_view_coalesce_key(
            "kiro",
            "core",
            3,
            &["b".to_string(), "a".to_string()],
            false,
        );
        let right = account_view_coalesce_key(
            "kiro",
            "core",
            3,
            &["a".to_string(), "b".to_string()],
            false,
        );
        assert_eq!(left, right);
        assert!(left.starts_with("kiro:acct-fill:core:3:"));
        assert_ne!(left, account_view_coalesce_key("kiro", "core", 3, &["a".to_string()], false));
    }

    #[test]
    fn kiro_status_write_through_preserves_route_fields() {
        let mut view = CachedKiroAccountView {
            generation: 7,
            account_name: "kiro-a".to_string(),
            profile_arn: Some("profile-a".to_string()),
            user_id: Some("user-a".to_string()),
            status: "active".to_string(),
            request_max_concurrency: Some(4),
            request_rpm_limit: 5,
            request_min_start_interval_ms: Some(100),
            last_error: None,
            disabled: false,
            minimum_remaining_credits_before_block: 5.0,
            manual_usage_limit: Some(90.0),
            pool_strategy: "default".to_string(),
            api_region: "us-east-1".to_string(),
            proxy: None,
            routing_identity: "user-a".to_string(),
            cached_balance: None,
            cached_cache: None,
        };
        let original = view.clone();
        let balance = AdminKiroBalanceView {
            current_usage: 20.0,
            usage_limit: 100.0,
            remaining: 80.0,
            upstream_usage_limit: None,
            manual_usage_limit: None,
            next_reset_at: None,
            subscription_title: None,
            user_id: Some("user-from-status".to_string()),
        };
        let cache = AdminKiroCacheView {
            status: "ready".to_string(),
            refresh_interval_seconds: 240,
            last_checked_at: Some(2_000),
            last_success_at: Some(2_000),
            error_message: None,
        };
        let update = AdminKiroStatusCacheUpdate {
            account_name: "kiro-a".to_string(),
            balance: Some(balance.clone()),
            refreshed_at_ms: 2_000,
            expires_at_ms: 242_000,
            cache: cache.clone(),
            last_error: None,
        };

        apply_kiro_status_update_to_cached_view(&mut view, &update);

        assert_eq!(view.cached_balance, Some(balance));
        assert_eq!(view.cached_cache, Some(cache));
        assert_eq!(view.generation, original.generation);
        assert_eq!(view.account_name, original.account_name);
        assert_eq!(view.profile_arn, original.profile_arn);
        assert_eq!(view.status, original.status);
        assert_eq!(view.proxy, original.proxy);
        assert_eq!(view.routing_identity, "user-from-status");
    }
}
