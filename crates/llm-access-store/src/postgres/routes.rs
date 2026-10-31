//! Provider route-candidate assembly and the `ProviderRouteStore` impl.
//!
//! SQL row loaders live in `route_candidates`. Valkey snapshot/view loading
//! lives in `cache_snapshots` / `cache_account_views`. This file turns those
//! inputs into `Provider*Route` lists and records resolve timing.
//!
//! See the API crate `route_selection` module for the full scheduling diagram.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};

use anyhow::Context;
use async_trait::async_trait;
use llm_access_core::{
    provider::RouteStrategy,
    store::{
        self as core_store, AdminCodexAccountStore, AdminKiroAccountStore, AdminKiroCacheView,
        AdminKiroStatusCacheUpdate, AuthenticatedKey, CodexRouteResolveReport,
        CodexRouteResolveTiming, KiroRouteResolveReport, KiroRouteResolveTiming,
        ManagedAccountRoute, ProviderAnthropicUpstreamResolution, ProviderAnthropicUpstreamRoute,
        ProviderCodexAuthUpdate, ProviderCodexRoute, ProviderKiroAuthUpdate, ProviderKiroRoute,
        ProviderRouteStore,
    },
};

use super::{
    cache_convert::proxy_from_cached_option,
    codex_routing::{
        codex_cached_error_message, minimal_codex_auth_json_for_access_token,
        sort_codex_routes_by_cached_quota,
    },
    decode::decode_codex_account_settings,
    elapsed_ms,
    json::decode_optional_json,
    proxy_support::resolve_provider_proxy_config_from_context,
    PostgresControlRepository, ProviderProxyResolutionContext,
};
use crate::records::{KeyRouteConfig, RuntimeConfigRecord};

impl PostgresControlRepository {
    pub(super) async fn resolve_route_account_names(
        &self,
        provider_type: &str,
        route: &KeyRouteConfig,
        default_active_account_names: Vec<String>,
    ) -> anyhow::Result<Vec<String>> {
        let strategy = route.route_strategy.as_deref().unwrap_or("auto");
        match strategy {
            "fixed" => {
                let account_name = if let Some(group_id) = route.account_group_id.as_deref() {
                    let group = self
                        .get_admin_account_group_row(group_id)
                        .await?
                        .with_context(|| {
                            format!("configured account_group_id `{group_id}` does not exist")
                        })?;
                    if group.provider_type != provider_type {
                        anyhow::bail!(
                            "configured account_group_id belongs to a different provider"
                        );
                    }
                    if group.account_names.len() != 1 {
                        anyhow::bail!(
                            "fixed route_strategy requires an account group with exactly one \
                             account"
                        );
                    }
                    group.account_names[0].clone()
                } else {
                    route
                        .fixed_account_name
                        .clone()
                        .filter(|value| !value.trim().is_empty())
                        .context("fixed route_strategy requires account_group_id")?
                };
                Ok(vec![account_name])
            },
            "auto" => {
                if let Some(group_id) = route.account_group_id.as_deref() {
                    let group = self
                        .get_admin_account_group_row(group_id)
                        .await?
                        .with_context(|| {
                            format!("configured account_group_id `{group_id}` does not exist")
                        })?;
                    if group.provider_type != provider_type {
                        anyhow::bail!(
                            "configured account_group_id belongs to a different provider"
                        );
                    }
                    if !group.account_names.is_empty() {
                        return Ok(group.account_names);
                    }
                }
                if let Some(account_names) =
                    decode_optional_json::<Vec<String>>(route.auto_account_names_json.as_deref())
                {
                    if !account_names.is_empty() {
                        return Ok(account_names);
                    }
                }
                Ok(default_active_account_names)
            },
            other => anyhow::bail!("unsupported route strategy `{other}`"),
        }
    }

    /// Resolve model preference group ids against the already-authorized key
    /// candidate pool.
    ///
    /// ```text
    /// key route config -> base candidates
    /// model -> group id -> group accounts
    ///                  \-> intersection with base candidates
    /// ```
    pub(super) async fn resolve_kiro_model_group_preferred_account_names(
        &self,
        route: &KeyRouteConfig,
        selected_account_names: &[String],
    ) -> anyhow::Result<BTreeMap<String, Vec<String>>> {
        let raw_preferences = decode_optional_json::<BTreeMap<String, String>>(
            route.kiro_model_group_preferences_json.as_deref(),
        )
        .unwrap_or_default();
        let preferences = core_store::normalize_kiro_model_group_preferences(raw_preferences);
        if preferences.is_empty() {
            return Ok(BTreeMap::new());
        }

        let selected = selected_account_names
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>();
        let mut resolved = BTreeMap::new();
        for (model, group_id) in preferences {
            let Some(group) = self.get_admin_account_group_row(&group_id).await? else {
                tracing::warn!(
                    group_id = %group_id,
                    model = %model,
                    "configured Kiro model group preference does not exist; skipping"
                );
                continue;
            };
            if group.provider_type != core_store::PROVIDER_KIRO {
                tracing::warn!(
                    group_id = %group_id,
                    model = %model,
                    provider_type = %group.provider_type,
                    "configured Kiro model group preference belongs to a different provider; \
                     skipping"
                );
                continue;
            }
            let account_names = group
                .account_names
                .into_iter()
                .filter(|account_name| selected.contains(account_name))
                .collect::<Vec<_>>();
            resolved.insert(model, account_names);
        }
        Ok(resolved)
    }
}
#[async_trait]
impl ProviderRouteStore for PostgresControlRepository {
    async fn save_codex_file_owner(
        &self,
        key_id: &str,
        file_id: &str,
        owner: &core_store::CodexFileOwner,
    ) -> anyhow::Result<()> {
        let json = serde_json::to_string(owner)?;
        let affected = self
            .client
            .execute(
                "INSERT INTO llm_codex_file_owners (key_id, file_id, owner_json) VALUES ($1, $2, \
                 $3::text::jsonb)
             ON CONFLICT (key_id, file_id) DO UPDATE SET owner_json = EXCLUDED.owner_json
             WHERE llm_codex_file_owners.owner_json = EXCLUDED.owner_json",
                &[&key_id, &file_id, &json],
            )
            .await?;
        anyhow::ensure!(affected == 1, "upstream file ownership conflict");
        Ok(())
    }

    async fn get_codex_file_owner(
        &self,
        key_id: &str,
        file_id: &str,
    ) -> anyhow::Result<Option<core_store::CodexFileOwner>> {
        self.client
            .query_opt(
                "SELECT owner_json::text FROM llm_codex_file_owners WHERE key_id = $1 AND file_id \
                 = $2",
                &[&key_id, &file_id],
            )
            .await?
            .map(|row| serde_json::from_str(&row.get::<_, String>(0)).map_err(Into::into))
            .transpose()
    }

    async fn resolve_codex_route(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderCodexRoute>> {
        Ok(self
            .resolve_codex_route_candidates(key)
            .await?
            .into_iter()
            .next())
    }

    async fn resolve_codex_route_candidates(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ProviderCodexRoute>> {
        Ok(self.resolve_codex_route_report(key).await?.routes)
    }

    async fn resolve_codex_route_candidates_for_limit(
        &self,
        key: &AuthenticatedKey,
        limit_id: Option<&str>,
    ) -> anyhow::Result<Vec<ProviderCodexRoute>> {
        Ok(self
            .resolve_codex_route_report_for_limit(key, limit_id)
            .await?
            .routes)
    }

    async fn resolve_codex_route_report(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<CodexRouteResolveReport> {
        self.resolve_codex_route_report_for_limit(key, None).await
    }

    /// API: in-process replica. Other processes: Valkey snapshot/views, then
    /// a bounded SQL fallback on stampede/timeout. Candidate *loading* only.
    async fn resolve_codex_route_report_for_limit(
        &self,
        key: &AuthenticatedKey,
        limit_id: Option<&str>,
    ) -> anyhow::Result<CodexRouteResolveReport> {
        if let Some(cache) = self.local_dispatch() {
            return Ok(cache.resolve_codex(key, limit_id));
        }
        let total_started = Instant::now();
        let mut timing = CodexRouteResolveTiming::default();
        let Some(snapshot) = self
            .load_codex_request_snapshot_cached(&key.key_id, &mut timing)
            .await?
        else {
            timing.total_ms = elapsed_ms(total_started);
            return Ok(CodexRouteResolveReport {
                routes: Vec::new(),
                timing,
            });
        };
        if snapshot.key.provider_type != core_store::PROVIDER_CODEX {
            timing.total_ms = elapsed_ms(total_started);
            return Ok(CodexRouteResolveReport {
                routes: Vec::new(),
                timing,
            });
        }
        let route_strategy_at_event = match snapshot.route_strategy.as_str() {
            "fixed" => RouteStrategy::Fixed,
            _ => RouteStrategy::Auto,
        };
        let account_group_id_at_event = snapshot.account_group_id_at_event.clone();
        let codex_status = self.load_codex_rate_limit_status_cached().await?;
        let status_by_account = codex_status
            .as_ref()
            .map(|status| {
                status
                    .accounts
                    .iter()
                    .cloned()
                    .map(|account| (account.name.clone(), account))
                    .collect::<BTreeMap<_, _>>()
            })
            .unwrap_or_default();
        let views_by_name = self
            .load_codex_account_views_cached(&snapshot.selected_account_names, &mut timing)
            .await?;
        let route_weight_tiers = views_by_name
            .iter()
            .map(|(name, view)| (name.clone(), view.route_weight_tier.clone()))
            .collect::<BTreeMap<_, _>>();
        let mut routes = Vec::new();
        for account_name in snapshot.selected_account_names {
            let Some(view) = views_by_name.get(&account_name).cloned() else {
                continue;
            };
            if view.status != core_store::KEY_STATUS_ACTIVE || view.routing_error.is_some() {
                continue;
            }
            let minimal_auth_json =
                minimal_codex_auth_json_for_access_token(view.access_token.as_deref());
            let cached_error_message = codex_cached_error_message(
                &account_name,
                view.last_error.as_deref(),
                view.last_refresh_at_ms,
                view.auth_refresh_enabled,
                &minimal_auth_json,
                &status_by_account,
            );
            routes.push(ProviderCodexRoute {
                rpm_identity: view
                    .account_id
                    .clone()
                    .unwrap_or_else(|| view.account_name.clone()),
                account_name: view.account_name,
                installation_id: view.installation_id,
                account_group_id_at_event: account_group_id_at_event.clone(),
                route_strategy_at_event,
                auth_json: String::new(),
                map_gpt53_codex_to_spark: view.map_gpt53_codex_to_spark,
                auth_refresh_enabled: view.auth_refresh_enabled,
                default_environment: view.default_environment,
                session_capacity: view.session_capacity,
                moderation_enabled: snapshot.moderation_enabled,
                codex_fast_enabled: snapshot.codex_fast_enabled,
                codex_fast_mode: snapshot.codex_fast_mode,
                codex_strict_session_rejection_enabled: snapshot
                    .codex_strict_session_rejection_enabled,
                codex_image_generation_enabled: snapshot.codex_image_generation_enabled,
                codex_image_direct_generation_enabled: snapshot
                    .codex_image_direct_generation_enabled,
                request_max_concurrency: snapshot.request_max_concurrency,
                request_min_start_interval_ms: snapshot.request_min_start_interval_ms,
                account_request_max_concurrency: view.request_max_concurrency,
                account_request_rpm_limit: view.request_rpm_limit,
                account_request_min_start_interval_ms: view.request_min_start_interval_ms,
                account_codex_fast_enabled: view.codex_fast_enabled,
                account_codex_image_generation_enabled: view.codex_image_generation_enabled,
                account_codex_image_generation_max_concurrency: view
                    .codex_image_generation_max_concurrency,
                cached_error_message,
                proxy: proxy_from_cached_option(view.proxy),
            });
        }
        let runtime_config = RuntimeConfigRecord {
            codex_weight_free: snapshot.codex_weight_free,
            codex_weight_plus: snapshot.codex_weight_plus,
            codex_weight_pro5x: snapshot.codex_weight_pro5x,
            codex_weight_pro20x: snapshot.codex_weight_pro20x,
            ..RuntimeConfigRecord::default()
        };
        sort_codex_routes_by_cached_quota(
            &mut routes,
            codex_status.as_ref(),
            &runtime_config,
            &route_weight_tiers,
            limit_id,
        );
        timing.candidate_count = routes.len() as u64;
        timing.total_ms = elapsed_ms(total_started);
        Ok(CodexRouteResolveReport {
            routes,
            timing,
        })
    }

    async fn resolve_codex_account_route(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<ProviderCodexRoute>> {
        if let Some(cache) = self.local_dispatch() {
            if let Some(route) = cache.direct_codex_route(account_name) {
                return Ok(Some(route));
            }
            // Tokens are the only evictable entries. A point refill also
            // repairs a cold/missing account view before OAuth or dispatch.
            self.apply_local_codex_account(account_name).await;
            return Ok(cache.direct_codex_route(account_name));
        }
        if self.request_cache.is_none() {
            return self.resolve_admin_codex_account_route(account_name).await;
        }
        let Some(view) = self
            .load_codex_account_views_cached(
                &[account_name.to_string()],
                &mut CodexRouteResolveTiming::default(),
            )
            .await?
            .remove(account_name)
        else {
            return Ok(None);
        };
        if view.status != core_store::KEY_STATUS_ACTIVE || view.routing_error.is_some() {
            return Ok(None);
        }
        let Some(auth) = self.load_codex_account_auth_cached(account_name).await? else {
            return Ok(None);
        };
        let status_by_account = self
            .load_codex_rate_limit_status_cached()
            .await?
            .map(|status| {
                status
                    .accounts
                    .into_iter()
                    .map(|account| (account.name.clone(), account))
                    .collect::<BTreeMap<_, _>>()
            })
            .unwrap_or_default();
        let cached_error_message = codex_cached_error_message(
            account_name,
            view.last_error.as_deref(),
            view.last_refresh_at_ms,
            view.auth_refresh_enabled,
            &auth.auth_json,
            &status_by_account,
        );
        Ok(Some(ProviderCodexRoute {
            rpm_identity: view
                .account_id
                .clone()
                .unwrap_or_else(|| view.account_name.clone()),
            account_name: view.account_name,
            installation_id: view.installation_id,
            account_group_id_at_event: None,
            route_strategy_at_event: RouteStrategy::Auto,
            auth_json: auth.auth_json,
            map_gpt53_codex_to_spark: view.map_gpt53_codex_to_spark,
            auth_refresh_enabled: view.auth_refresh_enabled,
            default_environment: view.default_environment,
            session_capacity: view.session_capacity,
            moderation_enabled: true,
            codex_fast_enabled: true,
            codex_fast_mode: core_store::CodexFastMode::Passthrough,
            codex_strict_session_rejection_enabled: false,
            codex_image_generation_enabled: true,
            codex_image_direct_generation_enabled: false,
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            account_request_max_concurrency: view.request_max_concurrency,
            account_request_rpm_limit: view.request_rpm_limit,
            account_request_min_start_interval_ms: view.request_min_start_interval_ms,
            account_codex_fast_enabled: view.codex_fast_enabled,
            account_codex_image_generation_enabled: view.codex_image_generation_enabled,
            account_codex_image_generation_max_concurrency: view
                .codex_image_generation_max_concurrency,
            cached_error_message,
            proxy: proxy_from_cached_option(view.proxy),
        }))
    }

    async fn resolve_cursor_route_candidates(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ManagedAccountRoute>> {
        self.resolve_cursor_routes(key).await
    }

    async fn resolve_kiro_route(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        Ok(self
            .resolve_kiro_route_candidates(key)
            .await?
            .routes
            .into_iter()
            .next())
    }

    /// API: in-process replica. Other processes: Valkey snapshot/views, then
    /// a bounded SQL fallback on stampede/timeout. Candidate *loading* only.
    async fn resolve_kiro_route_candidates(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<KiroRouteResolveReport> {
        if let Some(cache) = self.local_dispatch() {
            return Ok(cache.resolve_kiro(key));
        }
        let total_started = Instant::now();
        let mut timing = KiroRouteResolveTiming::default();
        let Some(snapshot) = self
            .load_kiro_request_snapshot_cached(&key.key_id, &mut timing)
            .await?
        else {
            timing.total_ms = elapsed_ms(total_started);
            return Ok(KiroRouteResolveReport {
                routes: Vec::new(),
                timing,
            });
        };
        if snapshot.key.provider_type != core_store::PROVIDER_KIRO {
            timing.total_ms = elapsed_ms(total_started);
            return Ok(KiroRouteResolveReport {
                routes: Vec::new(),
                timing,
            });
        }
        let route_strategy_at_event = match snapshot.route_strategy.as_str() {
            "fixed" => RouteStrategy::Fixed,
            _ => RouteStrategy::Auto,
        };
        let account_group_id_at_event = snapshot.account_group_id_at_event.clone();
        let views_by_name = self
            .load_kiro_account_views_cached(&snapshot.selected_account_names, &mut timing)
            .await?;
        let filter_started = Instant::now();
        let mut routes = Vec::new();
        let mut fallback_routes = Vec::new();
        let build_route = |view: crate::request_cache::CachedKiroAccountView| ProviderKiroRoute {
            account_name: view.account_name,
            account_group_id_at_event: account_group_id_at_event.clone(),
            route_strategy_at_event,
            auth_json: String::new(),
            pool_strategy: view.pool_strategy,
            profile_arn: view.profile_arn,
            api_region: view.api_region,
            upstream_headers_timeout_ms: snapshot.upstream_headers_timeout_ms,
            stream_idle_timeout_ms: snapshot.stream_idle_timeout_ms,
            rate_limit_cooldown_seconds: snapshot.rate_limit_cooldown_seconds,
            moderation_enabled: snapshot.moderation_enabled,
            request_validation_enabled: snapshot.request_validation_enabled,
            cache_estimation_enabled: snapshot.cache_estimation_enabled,
            zero_cache_debug_enabled: snapshot.zero_cache_debug_enabled,
            full_request_logging_enabled: snapshot.full_request_logging_enabled,
            policy_fallback_enabled: snapshot.policy_fallback_enabled,
            policy_fallback_model: snapshot.policy_fallback_model.clone(),
            remote_media_resolution_enabled: snapshot.remote_media_resolution_enabled,
            latency_routing_enabled: snapshot.latency_routing_enabled,
            thinking_guard_enabled: snapshot.thinking_guard_enabled,
            model_name_map_json: snapshot.model_name_map_json.clone(),
            model_group_preferred_account_names: snapshot
                .model_group_preferred_account_names
                .clone(),
            cache_kmodels_json: snapshot.cache_kmodels_json.clone(),
            cache_policy_json: snapshot.cache_policy_json.clone(),
            context_usage_min_request_tokens: snapshot.context_usage_min_request_tokens,
            compact_trigger_tokens: snapshot.compact_trigger_tokens,
            prefix_cache_mode: snapshot.prefix_cache_mode.clone(),
            prefix_cache_max_tokens: snapshot.prefix_cache_max_tokens,
            prefix_cache_entry_ttl_seconds: snapshot.prefix_cache_entry_ttl_seconds,
            conversation_anchor_max_entries: snapshot.conversation_anchor_max_entries,
            conversation_anchor_ttl_seconds: snapshot.conversation_anchor_ttl_seconds,
            billable_model_multipliers_json: snapshot.billable_model_multipliers_json.clone(),
            request_max_concurrency: snapshot.request_max_concurrency,
            request_min_start_interval_ms: snapshot.request_min_start_interval_ms,
            preferred_pool_strategy: snapshot.preferred_pool_strategy.clone(),
            account_request_max_concurrency: view.request_max_concurrency,
            account_request_rpm_limit: view.request_rpm_limit,
            account_request_min_start_interval_ms: view.request_min_start_interval_ms,
            proxy: proxy_from_cached_option(view.proxy),
            routing_identity: view.routing_identity,
            cached_status: view.cached_cache.as_ref().map(|cache| cache.status.clone()),
            cached_remaining_credits: view
                .cached_balance
                .as_ref()
                .map(|balance| balance.remaining),
            cached_balance: view.cached_balance,
            cached_cache: view.cached_cache,
            status_refresh_interval_seconds: snapshot.status_refresh_interval_seconds,
            minimum_remaining_credits_before_block: view.minimum_remaining_credits_before_block,
            manual_usage_limit: view.manual_usage_limit,
        };
        for account_name in &snapshot.selected_account_names {
            let Some(view) = views_by_name.get(account_name).cloned() else {
                continue;
            };
            if view.status != core_store::KEY_STATUS_ACTIVE || view.routing_error.is_some() {
                continue;
            }
            if view.disabled {
                continue;
            }
            if let Some(cache_view) = &view.cached_cache {
                if matches!(cache_view.status.as_str(), "disabled" | "quota_exhausted") {
                    continue;
                }
            }
            if has_terminal_kiro_auth_error(
                view.last_error.as_deref(),
                view.cached_cache
                    .as_ref()
                    .and_then(|cache| cache.error_message.as_deref()),
            ) {
                continue;
            }
            if view.cached_balance.as_ref().is_some_and(|balance| {
                balance.remaining <= 0.0
                    || balance.remaining <= view.minimum_remaining_credits_before_block
            }) {
                fallback_routes.push(build_route(view));
                continue;
            }
            routes.push(build_route(view));
        }
        if routes.len() < 2 {
            routes.extend(fallback_routes);
        }
        timing.filter_build_ms = elapsed_ms(filter_started);
        timing.candidate_count = routes.len() as u64;
        timing.total_ms = elapsed_ms(total_started);
        Ok(KiroRouteResolveReport {
            routes,
            timing,
        })
    }

    async fn resolve_anthropic_upstream_route_candidates(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ProviderAnthropicUpstreamRoute>> {
        Ok(self
            .resolve_anthropic_upstream_resolution(key)
            .await?
            .routes)
    }

    async fn resolve_anthropic_upstream_resolution(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<ProviderAnthropicUpstreamResolution> {
        if let Some(cache) = self.local_dispatch() {
            return Ok(cache.resolve_anthropic(key));
        }
        let mut kiro_snapshot_timing = KiroRouteResolveTiming::default();
        let Some(snapshot) = self
            .load_kiro_request_snapshot_cached(&key.key_id, &mut kiro_snapshot_timing)
            .await?
        else {
            kiro_snapshot_timing.total_ms = kiro_snapshot_timing.snapshot_load_ms();
            return Ok(ProviderAnthropicUpstreamResolution {
                kiro_snapshot_timing,
                ..ProviderAnthropicUpstreamResolution::disabled()
            });
        };
        if snapshot.key.provider_type != core_store::PROVIDER_KIRO {
            kiro_snapshot_timing.total_ms = kiro_snapshot_timing.snapshot_load_ms();
            return Ok(ProviderAnthropicUpstreamResolution {
                kiro_snapshot_timing,
                ..ProviderAnthropicUpstreamResolution::disabled()
            });
        }
        let pool_mode = core_store::canonical_anthropic_upstream_pool_mode(Some(
            &snapshot.anthropic_upstream_pool_mode,
        ));
        if pool_mode == core_store::ANTHROPIC_UPSTREAM_POOL_MODE_DISABLED {
            kiro_snapshot_timing.total_ms = kiro_snapshot_timing.snapshot_load_ms();
            return Ok(ProviderAnthropicUpstreamResolution {
                pool_mode,
                model_channel_preferences: BTreeMap::new(),
                routes: Vec::new(),
                kiro_snapshot_timing,
            });
        }
        let route_strategy_at_event = match snapshot.route_strategy.as_str() {
            "fixed" => RouteStrategy::Fixed,
            _ => RouteStrategy::Auto,
        };
        let proxy_configs_by_id = self
            .load_admin_proxy_configs_cached()
            .await?
            .into_iter()
            .map(|proxy| (proxy.id.clone(), proxy))
            .collect::<BTreeMap<_, _>>();
        let binding = self
            .load_admin_proxy_binding_from_configs(core_store::PROVIDER_KIRO, &proxy_configs_by_id)
            .await?;
        let proxy_context = ProviderProxyResolutionContext {
            proxy_configs_by_id,
            binding,
        };
        let mut routes = Vec::new();
        for row in self
            .load_active_anthropic_upstream_channel_rows_cached()
            .await?
            .into_iter()
        {
            if row.status != core_store::KEY_STATUS_ACTIVE || row.weight <= 0 {
                continue;
            }
            let Some(api_key) = row.api_key.filter(|value| !value.is_empty()) else {
                continue;
            };
            let proxy = match resolve_provider_proxy_config_from_context(
                &row.proxy_mode,
                row.proxy_config_id.as_deref(),
                &proxy_context,
            ) {
                Ok(proxy) => proxy,
                Err(err) => {
                    tracing::warn!(
                        channel = %row.channel_name,
                        error = %err,
                        "anthropic upstream channel proxy resolution failed; skipping channel"
                    );
                    continue;
                },
            };
            routes.push(ProviderAnthropicUpstreamRoute {
                channel_name: row.channel_name,
                pool_mode_at_event: pool_mode.clone(),
                account_group_id_at_event: snapshot.account_group_id_at_event.clone(),
                route_strategy_at_event,
                base_url: row.base_url,
                api_key,
                weight: row.weight.max(0) as u64,
                request_max_concurrency: snapshot.request_max_concurrency,
                request_min_start_interval_ms: snapshot.request_min_start_interval_ms,
                moderation_enabled: snapshot.moderation_enabled,
                channel_max_concurrency: row.max_concurrency.max(1) as u64,
                channel_rpm_limit: row.rpm_limit.max(1) as u64,
                channel_min_start_interval_ms: row.min_start_interval_ms.max(0) as u64,
                cache_hit_rate_limits: row.cache_hit_rate_limits,
                model_name_map_json: snapshot.model_name_map_json.clone(),
                billable_model_multipliers_json: snapshot.billable_model_multipliers_json.clone(),
                proxy,
            });
        }
        kiro_snapshot_timing.total_ms = kiro_snapshot_timing.snapshot_load_ms();
        Ok(ProviderAnthropicUpstreamResolution {
            pool_mode,
            model_channel_preferences: snapshot.model_channel_preferences,
            routes,
            kiro_snapshot_timing,
        })
    }

    async fn resolve_anthropic_upstream_pool_mode(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<String> {
        if let Some(cache) = self.local_dispatch() {
            return Ok(llm_access_core::store::canonical_anthropic_upstream_pool_mode(Some(
                &cache.resolve_anthropic(key).pool_mode,
            )));
        }
        let Some(snapshot) = self
            .load_kiro_request_snapshot_cached(&key.key_id, &mut KiroRouteResolveTiming::default())
            .await?
        else {
            return Ok(core_store::default_anthropic_upstream_pool_mode());
        };
        if snapshot.key.provider_type != core_store::PROVIDER_KIRO {
            return Ok(core_store::default_anthropic_upstream_pool_mode());
        }
        Ok(core_store::canonical_anthropic_upstream_pool_mode(Some(
            &snapshot.anthropic_upstream_pool_mode,
        )))
    }

    async fn resolve_kiro_account_route(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        if let Some(cache) = self.local_dispatch() {
            if let Some(route) = cache.direct_kiro_route(account_name) {
                return Ok(Some(route));
            }
            self.apply_local_kiro_account(account_name).await;
            return Ok(cache.direct_kiro_route(account_name));
        }
        if self.request_cache.is_none() {
            return self.resolve_admin_kiro_account_route(account_name).await;
        }
        let Some(view) = self
            .load_kiro_account_views_cached(
                &[account_name.to_string()],
                &mut KiroRouteResolveTiming::default(),
            )
            .await?
            .remove(account_name)
        else {
            return Ok(None);
        };
        if view.status != core_store::KEY_STATUS_ACTIVE || view.routing_error.is_some() {
            return Ok(None);
        }
        let Some(auth) = self.load_kiro_account_auth_cached(account_name).await? else {
            return Ok(None);
        };
        let runtime_config = self
            .load_runtime_config_record_cached()
            .await?
            .unwrap_or_default();
        Ok(Some(ProviderKiroRoute {
            account_name: view.account_name,
            account_group_id_at_event: None,
            route_strategy_at_event: RouteStrategy::Auto,
            auth_json: auth.auth_json,
            pool_strategy: view.pool_strategy,
            profile_arn: view.profile_arn,
            api_region: view.api_region,
            upstream_headers_timeout_ms: runtime_config.kiro_upstream_headers_timeout_ms.max(0)
                as u64,
            stream_idle_timeout_ms: runtime_config.kiro_stream_idle_timeout_ms.max(0) as u64,
            rate_limit_cooldown_seconds: runtime_config.kiro_rate_limit_cooldown_seconds as u64,
            moderation_enabled: true,
            request_validation_enabled: true,
            cache_estimation_enabled: true,
            zero_cache_debug_enabled: false,
            full_request_logging_enabled: false,
            policy_fallback_enabled: false,
            policy_fallback_model: core_store::default_kiro_policy_fallback_model(),
            remote_media_resolution_enabled: false,
            latency_routing_enabled: true,
            thinking_guard_enabled: false,
            model_name_map_json: "{}".to_string(),
            model_group_preferred_account_names: BTreeMap::new(),
            cache_kmodels_json: runtime_config.kiro_cache_kmodels_json,
            cache_policy_json: runtime_config.kiro_cache_policy_json,
            context_usage_min_request_tokens: runtime_config
                .kiro_context_usage_min_request_tokens
                .max(0) as u64,
            compact_trigger_tokens: runtime_config.kiro_compact_trigger_tokens.max(0) as u64,
            prefix_cache_mode: runtime_config.kiro_prefix_cache_mode,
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
            billable_model_multipliers_json: runtime_config.kiro_billable_model_multipliers_json,
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            preferred_pool_strategy: core_store::default_kiro_pool_strategy(),
            account_request_max_concurrency: view.request_max_concurrency,
            account_request_rpm_limit: view.request_rpm_limit,
            account_request_min_start_interval_ms: view.request_min_start_interval_ms,
            proxy: proxy_from_cached_option(view.proxy),
            routing_identity: view.routing_identity,
            cached_status: view.cached_cache.as_ref().map(|cache| cache.status.clone()),
            cached_remaining_credits: view
                .cached_balance
                .as_ref()
                .map(|balance| balance.remaining),
            cached_balance: view.cached_balance,
            cached_cache: view.cached_cache,
            status_refresh_interval_seconds: runtime_config
                .kiro_status_refresh_max_interval_seconds
                .max(0) as u64,
            minimum_remaining_credits_before_block: view.minimum_remaining_credits_before_block,
            manual_usage_limit: view.manual_usage_limit,
        }))
    }

    async fn save_kiro_auth_update(&self, update: ProviderKiroAuthUpdate) -> anyhow::Result<()> {
        let Some(mut record) = self.get_kiro_account_row(&update.account_name).await? else {
            anyhow::bail!("kiro account `{}` is not configured", update.account_name);
        };
        record.auth_json = update.auth_json.clone();
        record.auth_method = update.auth_method.clone();
        record.account_id = update.account_id.clone();
        record.profile_arn = update.profile_arn.clone();
        record.user_id = update.user_id.clone();
        record.status = update.status.clone();
        record.last_refresh_at_ms = Some(update.refreshed_at_ms);
        record.last_error = update.last_error.clone();
        record.updated_at_ms = update.refreshed_at_ms;
        self.upsert_kiro_account(&record).await?;
        if let Some(cache) = self.local_dispatch() {
            cache.apply_token_update(crate::local_dispatch_cache::TokenApply {
                provider: core_store::PROVIDER_KIRO,
                account_name: record.account_name.clone(),
                auth_json: record.auth_json.clone(),
                updated_at_ms: record.updated_at_ms,
                status: record.status.clone(),
                last_error: record.last_error.clone(),
                last_refresh_at_ms: record.last_refresh_at_ms,
                profile_arn: record.profile_arn.clone(),
                user_id: record.user_id.clone(),
                account_id: record.account_id.clone(),
            });
        }
        self.write_through_account_auth(
            core_store::PROVIDER_KIRO,
            &record.account_name,
            &record.auth_json,
            record.updated_at_ms,
        )
        .await;
        Ok(())
    }

    async fn save_codex_auth_update(&self, update: ProviderCodexAuthUpdate) -> anyhow::Result<()> {
        let Some(mut record) = self.get_codex_account_row(&update.account_name).await? else {
            anyhow::bail!("codex account `{}` is not configured", update.account_name);
        };
        let previous_principal_id = core_store::codex_auth_principal_id(&record.auth_json);
        record.auth_json = update.auth_json.clone();
        if update.account_id.is_some() {
            record.account_id = update.account_id.clone();
        }
        record.status = update.status.clone();
        record.last_refresh_at_ms = Some(update.refreshed_at_ms);
        record.last_error = update.last_error.clone();
        record.updated_at_ms = update.refreshed_at_ms;
        let changed = self
            .client
            .execute(
                "UPDATE llm_codex_accounts SET auth_json = $2::jsonb, account_id = $3,
                status = $4, last_refresh_at_ms = $5, last_error = $6, updated_at_ms = $5
             WHERE account_name = $1 AND auth_json = $7::jsonb",
                &[
                    &record.account_name,
                    &record.auth_json,
                    &record.account_id,
                    &record.status,
                    &record.updated_at_ms,
                    &record.last_error,
                    &update.expected_auth_json,
                ],
            )
            .await?;
        if changed == 0 {
            anyhow::bail!("Codex OAuth changed while refreshing credentials");
        }
        if let Some(cache) = self.local_dispatch() {
            cache.apply_token_update(crate::local_dispatch_cache::TokenApply {
                provider: core_store::PROVIDER_CODEX,
                account_name: record.account_name.clone(),
                auth_json: record.auth_json.clone(),
                updated_at_ms: record.updated_at_ms,
                status: record.status.clone(),
                last_error: record.last_error.clone(),
                last_refresh_at_ms: record.last_refresh_at_ms,
                profile_arn: None,
                user_id: None,
                account_id: record.account_id.clone(),
            });
        }
        let mut principal_ids = previous_principal_id.into_iter().collect::<Vec<_>>();
        if let Some(principal_id) = core_store::codex_auth_principal_id(&record.auth_json) {
            principal_ids.push(principal_id);
        }
        self.invalidate_codex_principal_cache(&principal_ids).await;
        self.write_through_account_auth(
            core_store::PROVIDER_CODEX,
            &record.account_name,
            &record.auth_json,
            record.updated_at_ms,
        )
        .await;
        Ok(())
    }

    async fn set_codex_account_auto_refresh_enabled(
        &self,
        account_name: &str,
        enabled: bool,
        updated_at_ms: i64,
    ) -> anyhow::Result<()> {
        let Some(mut record) = self.get_codex_account_row(account_name).await? else {
            anyhow::bail!("codex account `{account_name}` is not configured");
        };
        let mut settings = decode_codex_account_settings(&record.settings_json)?;
        if settings.auth_refresh_enabled == enabled {
            return Ok(());
        }
        settings.auth_refresh_enabled = enabled;
        record.settings_json =
            serde_json::to_string(&settings).context("serialize postgres codex settings")?;
        record.updated_at_ms = updated_at_ms;
        self.client
            .execute(
                "UPDATE llm_codex_accounts SET settings_json =
            jsonb_set(settings_json, '{auth_refresh_enabled}', to_jsonb($2::boolean)),
            updated_at_ms = $3 WHERE account_name = $1",
                &[&account_name, &enabled, &updated_at_ms],
            )
            .await?;
        if let Some(cache) = self.local_dispatch() {
            cache.apply_codex_auth_refresh_enabled(&record.account_name, enabled, updated_at_ms);
        }
        self.invalidate_account_cache(core_store::PROVIDER_CODEX, &record.account_name)
            .await;
        self.bump_dispatch_generation(core_store::PROVIDER_CODEX)
            .await;
        Ok(())
    }

    async fn mark_kiro_account_quota_exhausted(
        &self,
        account_name: &str,
        error_message: &str,
        checked_at_ms: i64,
    ) -> anyhow::Result<()> {
        let refresh_interval_seconds = self
            .load_runtime_config_record_cached()
            .await?
            .unwrap_or_default()
            .kiro_status_refresh_max_interval_seconds
            .max(0) as u64;
        self.save_admin_kiro_status_cache(AdminKiroStatusCacheUpdate {
            account_name: account_name.to_string(),
            balance: None,
            cache: AdminKiroCacheView {
                status: "quota_exhausted".to_string(),
                refresh_interval_seconds,
                last_checked_at: Some(checked_at_ms),
                last_success_at: Some(checked_at_ms),
                error_message: Some(error_message.to_string()),
            },
            refreshed_at_ms: checked_at_ms,
            expires_at_ms: checked_at_ms
                .saturating_add((refresh_interval_seconds as i64).saturating_mul(1000)),
            last_error: Some(error_message.to_string()),
        })
        .await
    }

    async fn save_kiro_status_cache_update(
        &self,
        update: AdminKiroStatusCacheUpdate,
    ) -> anyhow::Result<()> {
        self.save_admin_kiro_status_cache(update).await
    }
}

fn has_terminal_kiro_auth_error(account_error: Option<&str>, cache_error: Option<&str>) -> bool {
    [account_error, cache_error]
        .into_iter()
        .flatten()
        .any(core_store::kiro_error_is_auth_401)
}

#[cfg(test)]
mod tests {
    use super::has_terminal_kiro_auth_error;

    #[test]
    fn terminal_auth_errors_are_excluded_from_route_candidates() {
        assert!(has_terminal_kiro_auth_error(
            Some("authentication credentials rejected: 401 Unauthorized"),
            None
        ));
        assert!(has_terminal_kiro_auth_error(
            None,
            Some("social token refresh failed: 401 Unauthorized")
        ));
        assert!(!has_terminal_kiro_auth_error(
            Some("upstream request timed out"),
            Some("temporary transport error")
        ));
    }
}
