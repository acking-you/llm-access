//! Synchronous request-path reads. Never await and never call `DispatchSource`.
//!
//! A pending `DispatchFillTrace` from the last lazy fill is consumed once so
//! Usage can show `layers` / `terminal_layer` (`local_memory`, `valkey`,
//! `postgres`).

use std::time::Instant;

use llm_access_core::{
    provider::RouteStrategy,
    store::{
        AuthenticatedKey, CodexRouteResolveReport, CodexRouteResolveTiming, KiroRouteResolveReport,
        KiroRouteResolveTiming, ProviderAnthropicUpstreamResolution,
        ProviderAnthropicUpstreamRoute, ProviderCodexRoute, ProviderKiroRoute, KEY_STATUS_ACTIVE,
    },
};

use super::{
    replica::{KeyDispatchEntry, KiroRoutingEntry, TokenEntry},
    DispatchFillTrace, LocalDispatchCache,
};

fn kiro_schedulable(view: &KiroRoutingEntry) -> bool {
    if view.status != KEY_STATUS_ACTIVE || view.disabled {
        return false;
    }
    if let Some(cache_view) = &view.cached_cache {
        if matches!(cache_view.status.as_str(), "disabled" | "quota_exhausted") {
            return false;
        }
    }
    if has_terminal_kiro_auth_error(
        view.last_error.as_deref(),
        view.cached_cache
            .as_ref()
            .and_then(|cache| cache.error_message.as_deref()),
    ) {
        return false;
    }
    if view.cached_balance.as_ref().is_some_and(|balance| {
        balance.remaining <= 0.0 || balance.remaining <= view.minimum_remaining_credits_before_block
    }) {
        return false;
    }
    true
}

fn has_terminal_kiro_auth_error(account_error: Option<&str>, cache_error: Option<&str>) -> bool {
    [account_error, cache_error]
        .into_iter()
        .flatten()
        .any(llm_access_core::store::kiro_error_is_auth_401)
}

fn resolve_layers(
    fill: Option<DispatchFillTrace>,
    total_ms: i64,
) -> (String, String, Vec<llm_access_core::store::DispatchLayerSample>) {
    if let Some(fill) = fill {
        return (fill.terminal_layer.clone(), fill.terminal_layer, fill.layers);
    }
    ("local_memory".to_string(), "local_memory".to_string(), vec![
        llm_access_core::store::DispatchLayerSample {
            layer: "local_memory".to_string(),
            hit: true,
            ms: total_ms,
            keys_tried: None,
            keys_hit: None,
            rows: None,
        },
    ])
}

fn memory_kiro_timing(
    cache: &LocalDispatchCache,
    selected: u64,
    loaded: u64,
    candidates: u64,
    filter_build_ms: i64,
    total_ms: i64,
    fill: Option<DispatchFillTrace>,
) -> KiroRouteResolveTiming {
    let replica = cache.replica.load();
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0);
    let (source, terminal_layer, layers) = resolve_layers(fill, total_ms);
    KiroRouteResolveTiming {
        total_ms,
        snapshot_cache_hit: terminal_layer == "local_memory",
        account_view_selected_count: selected,
        account_view_missing_count: 0,
        account_view_loaded_count: loaded,
        filter_build_ms,
        candidate_count: candidates,
        source,
        ready: cache.ready(),
        routing_epoch: replica.routing.routing_epoch,
        token_epoch: replica.tokens.token_epoch,
        routing_lag_ms: now_ms.saturating_sub(replica.routing.hydrated_at_ms),
        terminal_layer,
        layers,
        ..KiroRouteResolveTiming::default()
    }
}

fn memory_codex_timing(
    cache: &LocalDispatchCache,
    candidates: u64,
    total_ms: i64,
    fill: Option<DispatchFillTrace>,
) -> CodexRouteResolveTiming {
    let replica = cache.replica.load();
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0);
    let (source, terminal_layer, layers) = resolve_layers(fill, total_ms);
    CodexRouteResolveTiming {
        total_ms,
        candidate_count: candidates,
        source,
        ready: cache.ready(),
        routing_epoch: replica.routing.routing_epoch,
        token_epoch: replica.tokens.token_epoch,
        routing_lag_ms: now_ms.saturating_sub(replica.routing.hydrated_at_ms),
        terminal_layer,
        layers,
        ..CodexRouteResolveTiming::default()
    }
}

impl LocalDispatchCache {
    fn touch_kiro_accounts(&self, names: &[String]) {
        if names.is_empty() {
            return;
        }
        let now = super::unix_ms();
        self.rcu_quiet(|replica| {
            for name in names {
                if let Some(account) = replica.routing.kiro_accounts.get_mut(name) {
                    account.last_access_ms = now;
                }
                if let Some(token) = replica.tokens.kiro_auth.get_mut(name) {
                    token.last_access_ms = now;
                }
            }
        });
    }

    /// Account names for background refresh when the replica is fully hydrated.
    pub fn kiro_inventory_targets(&self) -> Vec<llm_access_core::store::KiroStatusRefreshTarget> {
        let replica = self.replica.load();
        replica
            .routing
            .kiro_accounts
            .values()
            .map(|account| llm_access_core::store::KiroStatusRefreshTarget {
                name: account.account_name.clone(),
                disabled: account.disabled,
                refresh_interval_seconds: replica
                    .routing
                    .runtime
                    .kiro_status_refresh_max_interval_seconds
                    .max(0) as u64,
                last_success_at: account
                    .cached_cache
                    .as_ref()
                    .and_then(|cache| cache.last_success_at),
            })
            .collect()
    }

    /// Codex refresh inventory when the replica is fully hydrated.
    pub fn codex_inventory_targets(&self) -> Vec<llm_access_core::store::CodexStatusRefreshTarget> {
        let replica = self.replica.load();
        replica
            .routing
            .codex_accounts
            .values()
            .map(|account| llm_access_core::store::CodexStatusRefreshTarget {
                name: account.account_name.clone(),
                status: account.status.clone(),
                auto_reset_rate_limit_enabled: false,
                auto_reset_rate_limit_threshold_percent: 3,
            })
            .collect()
    }

    /// Look up a key by secret hash. Tombstones are not consulted.
    pub fn authenticate(&self, key_hash: &str) -> Option<AuthenticatedKey> {
        let replica = self.replica.load();
        let key_id = replica.routing.keys_by_hash.get(key_hash)?;
        replica
            .routing
            .keys_by_id
            .get(key_id)
            .map(KeyDispatchEntry::authenticated_key)
    }

    /// Filter selected Kiro accounts from the live maps.
    pub fn resolve_kiro(&self, key: &AuthenticatedKey) -> KiroRouteResolveReport {
        let started = Instant::now();
        let replica = self.replica.load();
        let Some(entry) = replica.routing.keys_by_id.get(&key.key_id) else {
            self.note_resolve_miss();
            return KiroRouteResolveReport {
                routes: Vec::new(),
                timing: memory_kiro_timing(
                    self,
                    0,
                    0,
                    0,
                    0,
                    elapsed_ms(started),
                    self.take_fill_trace(&key.key_id),
                ),
            };
        };
        if entry.provider_type != llm_access_core::store::PROVIDER_KIRO {
            return KiroRouteResolveReport {
                routes: Vec::new(),
                timing: memory_kiro_timing(
                    self,
                    0,
                    0,
                    0,
                    0,
                    elapsed_ms(started),
                    self.take_fill_trace(&key.key_id),
                ),
            };
        }
        let selected = entry.selected_account_names.len() as u64;
        let filter_started = Instant::now();
        let mut routes = Vec::new();
        let mut loaded = 0u64;
        for name in &entry.selected_account_names {
            let Some(view) = replica.routing.kiro_accounts.get(name) else {
                continue;
            };
            loaded = loaded.saturating_add(1);
            if !kiro_schedulable(view) {
                continue;
            }
            routes.push(build_kiro_route(entry, view));
        }
        let names = entry.selected_account_names.clone();
        let fill = self.take_fill_trace(&key.key_id);
        drop(replica);
        self.touch_kiro_accounts(&names);
        self.note_resolve_hit();
        let filter_build_ms = elapsed_ms(filter_started);
        let candidate_count = routes.len() as u64;
        KiroRouteResolveReport {
            routes,
            timing: memory_kiro_timing(
                self,
                selected,
                loaded,
                candidate_count,
                filter_build_ms,
                elapsed_ms(started),
                fill,
            ),
        }
    }

    /// Filter selected Codex accounts from the live maps.
    pub fn resolve_codex(&self, key: &AuthenticatedKey) -> CodexRouteResolveReport {
        let started = Instant::now();
        let replica = self.replica.load();
        let Some(entry) = replica.routing.keys_by_id.get(&key.key_id) else {
            self.note_resolve_miss();
            return CodexRouteResolveReport {
                routes: Vec::new(),
                timing: memory_codex_timing(
                    self,
                    0,
                    elapsed_ms(started),
                    self.take_fill_trace(&key.key_id),
                ),
            };
        };
        if entry.provider_type != llm_access_core::store::PROVIDER_CODEX {
            return CodexRouteResolveReport {
                routes: Vec::new(),
                timing: memory_codex_timing(
                    self,
                    0,
                    elapsed_ms(started),
                    self.take_fill_trace(&key.key_id),
                ),
            };
        }
        let mut routes = Vec::new();
        let mut route_weight_tiers = std::collections::BTreeMap::new();
        for name in &entry.selected_account_names {
            let Some(view) = replica.routing.codex_accounts.get(name) else {
                continue;
            };
            if view.status != KEY_STATUS_ACTIVE {
                continue;
            }
            let auth_json = replica
                .tokens
                .codex_auth
                .get(name)
                .map(|token| token.auth_json.as_str())
                .unwrap_or("");
            let cached_error_message = crate::postgres::codex_routing::codex_cached_error_message(
                name,
                view.last_error.as_deref(),
                view.last_refresh_at_ms,
                view.auth_refresh_enabled,
                auth_json,
                &Default::default(),
            );
            if cached_error_message
                .as_deref()
                .is_some_and(llm_access_core::store::is_terminal_codex_auth_error)
            {
                continue;
            }
            route_weight_tiers.insert(name.clone(), view.route_weight_tier.clone());
            routes.push(build_codex_route(entry, view, cached_error_message));
        }
        crate::postgres::codex_routing::sort_codex_routes_by_cached_quota(
            &mut routes,
            replica.routing.codex_rate_limit.as_ref(),
            &replica.routing.runtime,
            &route_weight_tiers,
            None,
        );
        let fill = self.take_fill_trace(&key.key_id);
        let candidate_count = routes.len() as u64;
        self.note_resolve_hit();
        CodexRouteResolveReport {
            routes,
            timing: memory_codex_timing(self, candidate_count, elapsed_ms(started), fill),
        }
    }

    /// Resolve direct Anthropic channels from the replica.
    pub fn resolve_anthropic(&self, key: &AuthenticatedKey) -> ProviderAnthropicUpstreamResolution {
        let started = Instant::now();
        let replica = self.replica.load();
        let Some(entry) = replica.routing.keys_by_id.get(&key.key_id) else {
            return ProviderAnthropicUpstreamResolution {
                kiro_snapshot_timing: memory_kiro_timing(
                    self,
                    0,
                    0,
                    0,
                    0,
                    elapsed_ms(started),
                    None,
                ),
                ..ProviderAnthropicUpstreamResolution::disabled()
            };
        };
        if entry.provider_type != llm_access_core::store::PROVIDER_KIRO {
            return ProviderAnthropicUpstreamResolution {
                kiro_snapshot_timing: memory_kiro_timing(
                    self,
                    0,
                    0,
                    0,
                    0,
                    elapsed_ms(started),
                    None,
                ),
                ..ProviderAnthropicUpstreamResolution::disabled()
            };
        }
        let pool_mode = llm_access_core::store::canonical_anthropic_upstream_pool_mode(Some(
            &entry.policy.anthropic_upstream_pool_mode,
        ));
        if pool_mode == llm_access_core::store::ANTHROPIC_UPSTREAM_POOL_MODE_DISABLED {
            return ProviderAnthropicUpstreamResolution {
                pool_mode,
                model_channel_preferences: Default::default(),
                routes: Vec::new(),
                kiro_snapshot_timing: memory_kiro_timing(
                    self,
                    0,
                    0,
                    0,
                    0,
                    elapsed_ms(started),
                    None,
                ),
            };
        }
        let route_strategy_at_event = match entry.route_strategy.as_str() {
            "fixed" => RouteStrategy::Fixed,
            _ => RouteStrategy::Auto,
        };
        let mut routes = Vec::new();
        for channel in replica.routing.anthropic_channels.values() {
            if channel.status != KEY_STATUS_ACTIVE || channel.weight <= 0 {
                continue;
            }
            let Some(api_key) = channel
                .api_key
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
            else {
                continue;
            };
            routes.push(ProviderAnthropicUpstreamRoute {
                channel_name: channel.channel_name.clone(),
                pool_mode_at_event: pool_mode.clone(),
                account_group_id_at_event: entry.account_group_id.clone(),
                route_strategy_at_event,
                base_url: channel.base_url.clone(),
                api_key: api_key.to_string(),
                weight: channel.weight.max(0) as u64,
                request_max_concurrency: entry.policy.request_max_concurrency,
                request_min_start_interval_ms: entry.policy.request_min_start_interval_ms,
                moderation_enabled: entry.policy.moderation_enabled,
                channel_max_concurrency: channel.max_concurrency.max(1) as u64,
                channel_rpm_limit: channel.rpm_limit.max(1) as u64,
                channel_min_start_interval_ms: channel.min_start_interval_ms.max(0) as u64,
                cache_hit_rate_limits: channel.cache_hit_rate_limits.clone(),
                model_name_map_json: entry.policy.model_name_map_json.clone(),
                billable_model_multipliers_json: entry
                    .policy
                    .billable_model_multipliers_json
                    .clone(),
                proxy: channel.proxy.clone(),
            });
        }
        ProviderAnthropicUpstreamResolution {
            pool_mode,
            model_channel_preferences: entry.policy.model_channel_preferences.clone(),
            routes,
            kiro_snapshot_timing: memory_kiro_timing(self, 0, 0, 0, 0, elapsed_ms(started), None),
        }
    }

    /// Overlay auth/proxy/caps onto a selected Kiro route.
    pub fn overlay_kiro_route(&self, mut route: ProviderKiroRoute) -> Option<ProviderKiroRoute> {
        let replica = self.replica.load();
        let view = replica.routing.kiro_accounts.get(&route.account_name)?;
        let token = replica.tokens.kiro_auth.get(&route.account_name);
        overlay_kiro_from_memory(&mut route, view, token);
        Some(route)
    }

    /// Overlay auth/proxy/caps onto a selected Codex route.
    pub fn overlay_codex_route(&self, mut route: ProviderCodexRoute) -> Option<ProviderCodexRoute> {
        let replica = self.replica.load();
        let view = replica.routing.codex_accounts.get(&route.account_name)?;
        let token = replica.tokens.codex_auth.get(&route.account_name);
        overlay_codex_from_memory(&mut route, view, token);
        Some(route)
    }
}

fn elapsed_ms(started: Instant) -> i64 {
    started.elapsed().as_millis().min(i64::MAX as u128) as i64
}

fn build_kiro_route(key: &KeyDispatchEntry, view: &KiroRoutingEntry) -> ProviderKiroRoute {
    ProviderKiroRoute {
        account_name: view.account_name.clone(),
        account_group_id_at_event: key.account_group_id.clone(),
        route_strategy_at_event: key.route_strategy(),
        auth_json: String::new(),
        pool_strategy: view.pool_strategy.clone(),
        profile_arn: view.profile_arn.clone(),
        api_region: view.api_region.clone(),
        upstream_headers_timeout_ms: key.policy.upstream_headers_timeout_ms,
        stream_idle_timeout_ms: key.policy.stream_idle_timeout_ms,
        moderation_enabled: key.policy.moderation_enabled,
        request_validation_enabled: key.policy.request_validation_enabled,
        cache_estimation_enabled: key.policy.cache_estimation_enabled,
        zero_cache_debug_enabled: key.policy.zero_cache_debug_enabled,
        full_request_logging_enabled: key.policy.full_request_logging_enabled,
        policy_fallback_enabled: key.policy.policy_fallback_enabled,
        policy_fallback_model: key.policy.policy_fallback_model.clone(),
        remote_media_resolution_enabled: key.policy.remote_media_resolution_enabled,
        latency_routing_enabled: key.policy.latency_routing_enabled,
        thinking_guard_enabled: key.policy.thinking_guard_enabled,
        model_name_map_json: key.policy.model_name_map_json.clone(),
        model_group_preferred_account_names: key.policy.model_group_preferred_account_names.clone(),
        cache_kmodels_json: key.policy.cache_kmodels_json.clone(),
        cache_policy_json: key.policy.cache_policy_json.clone(),
        context_usage_min_request_tokens: key.policy.context_usage_min_request_tokens,
        compact_trigger_tokens: key.policy.compact_trigger_tokens,
        prefix_cache_mode: key.policy.prefix_cache_mode.clone(),
        prefix_cache_max_tokens: key.policy.prefix_cache_max_tokens,
        prefix_cache_entry_ttl_seconds: key.policy.prefix_cache_entry_ttl_seconds,
        conversation_anchor_max_entries: key.policy.conversation_anchor_max_entries,
        conversation_anchor_ttl_seconds: key.policy.conversation_anchor_ttl_seconds,
        billable_model_multipliers_json: key.policy.billable_model_multipliers_json.clone(),
        request_max_concurrency: key.policy.request_max_concurrency,
        request_min_start_interval_ms: key.policy.request_min_start_interval_ms,
        preferred_pool_strategy: key.policy.preferred_pool_strategy.clone(),
        account_request_max_concurrency: view.request_max_concurrency,
        account_request_rpm_limit: view.request_rpm_limit,
        account_request_min_start_interval_ms: view.request_min_start_interval_ms,
        proxy: view.proxy.clone(),
        routing_identity: view.routing_identity.clone(),
        cached_status: view.cached_cache.as_ref().map(|cache| cache.status.clone()),
        cached_remaining_credits: view
            .cached_balance
            .as_ref()
            .map(|balance| balance.remaining),
        cached_balance: view.cached_balance.clone(),
        cached_cache: view.cached_cache.clone(),
        status_refresh_interval_seconds: key.policy.status_refresh_interval_seconds,
        minimum_remaining_credits_before_block: view.minimum_remaining_credits_before_block,
        manual_usage_limit: view.manual_usage_limit,
    }
}

fn build_codex_route(
    key: &KeyDispatchEntry,
    view: &super::replica::CodexRoutingEntry,
    cached_error_message: Option<String>,
) -> ProviderCodexRoute {
    ProviderCodexRoute {
        rpm_identity: view
            .account_id
            .clone()
            .unwrap_or_else(|| view.account_name.clone()),
        account_name: view.account_name.clone(),
        installation_id: view.installation_id.clone(),
        account_group_id_at_event: key.account_group_id.clone(),
        route_strategy_at_event: key.route_strategy(),
        auth_json: String::new(),
        map_gpt53_codex_to_spark: view.map_gpt53_codex_to_spark,
        auth_refresh_enabled: view.auth_refresh_enabled,
        moderation_enabled: key.policy.moderation_enabled,
        codex_fast_enabled: key.policy.codex_fast_enabled,
        codex_strict_session_rejection_enabled: key.policy.codex_strict_session_rejection_enabled,
        codex_image_generation_enabled: key.policy.codex_image_generation_enabled,
        codex_image_direct_generation_enabled: key.policy.codex_image_direct_generation_enabled,
        request_max_concurrency: key.policy.request_max_concurrency,
        request_min_start_interval_ms: key.policy.request_min_start_interval_ms,
        account_request_max_concurrency: view.request_max_concurrency,
        account_request_min_start_interval_ms: view.request_min_start_interval_ms,
        account_request_rpm_limit: view.request_rpm_limit,
        account_codex_image_generation_enabled: view.codex_image_generation_enabled,
        account_codex_image_generation_max_concurrency: view.codex_image_generation_max_concurrency,
        cached_error_message,
        proxy: view.proxy.clone(),
    }
}

fn overlay_kiro_from_memory(
    route: &mut ProviderKiroRoute,
    view: &KiroRoutingEntry,
    token: Option<&TokenEntry>,
) {
    if let Some(token) = token {
        route.auth_json = token.auth_json.clone();
    }
    route.profile_arn = view.profile_arn.clone();
    route.api_region = view.api_region.clone();
    route.account_request_max_concurrency = view.request_max_concurrency;
    route.account_request_min_start_interval_ms = view.request_min_start_interval_ms;
    route.proxy = view.proxy.clone();
    route.cached_balance = view.cached_balance.clone();
    route.cached_cache = view.cached_cache.clone();
}

fn overlay_codex_from_memory(
    route: &mut ProviderCodexRoute,
    view: &super::replica::CodexRoutingEntry,
    token: Option<&TokenEntry>,
) {
    if let Some(token) = token {
        route.auth_json = token.auth_json.clone();
    }
    route.installation_id = view.installation_id.clone();
    route.map_gpt53_codex_to_spark = view.map_gpt53_codex_to_spark;
    route.auth_refresh_enabled = view.auth_refresh_enabled;
    route.account_codex_image_generation_enabled = view.codex_image_generation_enabled;
    route.account_codex_image_generation_max_concurrency =
        view.codex_image_generation_max_concurrency;
    route.proxy = view.proxy.clone();
}
