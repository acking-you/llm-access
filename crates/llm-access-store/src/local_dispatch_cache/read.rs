//! Synchronous request-path reads. Never await and never call `DispatchSource`.
//!
//! A pending `DispatchFillTrace` from the last lazy fill is consumed once so
//! Usage can show `layers` / `terminal_layer` (`local_memory`, `valkey`,
//! `postgres`).
//!
//! ```text
//! local_memory hit  ───────────────────────────────> terminal
//! local_memory miss ─> Valkey hit ─────────────────> terminal
//! local_memory miss ─> Valkey miss ─> Postgres hit ─> terminal
//! ```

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
    replica::{KeyDispatchEntry, KiroRoutingEntry},
    DispatchFillTrace, LocalDispatchCache,
};

fn kiro_healthy(view: &KiroRoutingEntry) -> bool {
    if view.status != KEY_STATUS_ACTIVE || view.disabled || view.routing_error.is_some() {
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
    true
}

fn kiro_schedulable(view: &KiroRoutingEntry) -> bool {
    if !kiro_healthy(view) {
        return false;
    }
    if view.cached_balance.as_ref().is_some_and(|balance| {
        balance.remaining <= 0.0 || balance.remaining <= view.minimum_remaining_credits_before_block
    }) {
        return false;
    }
    true
}

/// Keep a healthy account with a stale/zero cached balance available as a
/// bounded dispatch fallback. The request path still prefers accounts with
/// usable cached credit; this only prevents one stale quota snapshot from
/// collapsing an otherwise multi-account pool to a single route.
fn kiro_fallback_schedulable(view: &KiroRoutingEntry) -> bool {
    kiro_healthy(view)
        && view.cached_balance.as_ref().is_some_and(|balance| {
            balance.remaining <= 0.0
                || balance.remaining <= view.minimum_remaining_credits_before_block
        })
}

fn has_terminal_kiro_auth_error(account_error: Option<&str>, cache_error: Option<&str>) -> bool {
    [account_error, cache_error]
        .into_iter()
        .flatten()
        .any(llm_access_core::store::kiro_error_is_auth_401)
}

fn resolve_layers(
    fill: Option<DispatchFillTrace>,
    total_us: u64,
) -> (String, String, Vec<llm_access_core::store::DispatchLayerSample>) {
    if let Some(fill) = fill {
        return (fill.terminal_layer.clone(), fill.terminal_layer, fill.layers);
    }
    ("local_memory".to_string(), "local_memory".to_string(), vec![
        llm_access_core::store::DispatchLayerSample {
            layer: "local_memory".to_string(),
            hit: true,
            ms: (total_us / 1_000).min(i64::MAX as u64) as i64,
            us: Some(total_us),
            keys_tried: None,
            keys_hit: None,
            rows: None,
        },
    ])
}

fn layers_total_us(layers: &[llm_access_core::store::DispatchLayerSample]) -> u64 {
    layers.iter().fold(0u64, |total, layer| {
        total.saturating_add(layer.us.unwrap_or_else(|| layer.ms.max(0) as u64 * 1_000))
    })
}

fn memory_kiro_timing(
    cache: &LocalDispatchCache,
    selected: u64,
    loaded: u64,
    candidates: u64,
    filter_build_us: u64,
    total_us: u64,
    fill: Option<DispatchFillTrace>,
) -> KiroRouteResolveTiming {
    let replica = cache.replica.load();
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0);
    let (source, terminal_layer, layers) = resolve_layers(fill, total_us);
    cache.note_resolve_trace(&layers, &terminal_layer, total_us);
    let pass_total_us = layers_total_us(&layers);
    KiroRouteResolveTiming {
        total_ms: (total_us / 1_000).min(i64::MAX as u64) as i64,
        total_us,
        snapshot_cache_hit: terminal_layer == "local_memory",
        account_view_selected_count: selected,
        account_view_missing_count: 0,
        account_view_loaded_count: loaded,
        filter_build_ms: (filter_build_us / 1_000).min(i64::MAX as u64) as i64,
        filter_build_us,
        candidate_count: candidates,
        source,
        ready: cache.ready(),
        routing_epoch: replica.routing.routing_epoch,
        token_epoch: replica.tokens.token_epoch,
        routing_lag_ms: now_ms.saturating_sub(replica.routing.hydrated_at_ms),
        passes: vec![llm_access_core::store::DispatchResolvePass {
            total_us: pass_total_us,
            layers: layers.clone(),
            terminal_layer: terminal_layer.clone(),
        }],
        terminal_layer,
        layers,
        ..KiroRouteResolveTiming::default()
    }
}

fn memory_codex_timing(
    cache: &LocalDispatchCache,
    candidates: u64,
    total_us: u64,
    fill: Option<DispatchFillTrace>,
) -> CodexRouteResolveTiming {
    let replica = cache.replica.load();
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0);
    let (source, terminal_layer, layers) = resolve_layers(fill, total_us);
    cache.note_resolve_trace(&layers, &terminal_layer, total_us);
    let pass_total_us = layers_total_us(&layers);
    CodexRouteResolveTiming {
        total_ms: (total_us / 1_000).min(i64::MAX as u64) as i64,
        total_us,
        candidate_count: candidates,
        source,
        ready: cache.ready(),
        routing_epoch: replica.routing.routing_epoch,
        token_epoch: replica.tokens.token_epoch,
        routing_lag_ms: now_ms.saturating_sub(replica.routing.hydrated_at_ms),
        passes: vec![llm_access_core::store::DispatchResolvePass {
            total_us: pass_total_us,
            layers: layers.clone(),
            terminal_layer: terminal_layer.clone(),
        }],
        terminal_layer,
        layers,
        ..CodexRouteResolveTiming::default()
    }
}

impl LocalDispatchCache {
    /// Account names for background refresh when the replica is fully hydrated.
    pub fn kiro_inventory_targets(&self) -> Vec<llm_access_core::store::KiroStatusRefreshTarget> {
        let replica = self.replica.load();
        let mut targets = replica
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
            .collect::<Vec<_>>();
        targets.sort_unstable_by(|left, right| left.name.cmp(&right.name));
        targets
    }

    /// Codex refresh inventory when the replica is fully hydrated.
    pub fn codex_inventory_targets(&self) -> Vec<llm_access_core::store::CodexStatusRefreshTarget> {
        let replica = self.replica.load();
        let mut targets = replica
            .routing
            .codex_accounts
            .values()
            .map(|account| llm_access_core::store::CodexStatusRefreshTarget {
                name: account.account_name.clone(),
                status: account.status.clone(),
                auto_reset_rate_limit_enabled: account.auto_reset_rate_limit_enabled,
                auto_reset_rate_limit_threshold_percent: account
                    .auto_reset_rate_limit_threshold_percent,
            })
            .collect::<Vec<_>>();
        targets.sort_unstable_by(|left, right| left.name.cmp(&right.name));
        targets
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
                    elapsed_us(started),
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
                    elapsed_us(started),
                    self.take_fill_trace(&key.key_id),
                ),
            };
        }
        let selected = entry.selected_account_names.len() as u64;
        let filter_started = Instant::now();
        let mut routes = Vec::new();
        let mut fallback_routes = Vec::new();
        let mut loaded = 0u64;
        for name in &entry.selected_account_names {
            let Some(view) = replica.routing.kiro_accounts.get(name) else {
                continue;
            };
            loaded = loaded.saturating_add(1);
            if !kiro_schedulable(view) {
                if kiro_fallback_schedulable(view) {
                    fallback_routes.push(build_kiro_route(entry, view));
                }
                continue;
            }
            routes.push(build_kiro_route(entry, view));
        }
        if routes.len() < 2 {
            routes.extend(fallback_routes);
        }
        let fill = self.take_fill_trace(&key.key_id);
        drop(replica);
        if loaded == selected {
            self.note_resolve_hit();
        } else {
            self.note_resolve_miss();
        }
        let filter_build_us = elapsed_us(filter_started);
        let candidate_count = routes.len() as u64;
        KiroRouteResolveReport {
            routes,
            timing: memory_kiro_timing(
                self,
                selected,
                loaded,
                candidate_count,
                filter_build_us,
                elapsed_us(started),
                fill,
            ),
        }
    }

    /// Filter selected Codex accounts from the live maps.
    pub fn resolve_codex(
        &self,
        key: &AuthenticatedKey,
        limit_id: Option<&str>,
    ) -> CodexRouteResolveReport {
        let started = Instant::now();
        let replica = self.replica.load();
        let Some(entry) = replica.routing.keys_by_id.get(&key.key_id) else {
            self.note_resolve_miss();
            return CodexRouteResolveReport {
                routes: Vec::new(),
                timing: memory_codex_timing(
                    self,
                    0,
                    elapsed_us(started),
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
                    elapsed_us(started),
                    self.take_fill_trace(&key.key_id),
                ),
            };
        }
        let selected = entry.selected_account_names.len() as u64;
        let mut loaded = 0u64;
        let mut routes = Vec::new();
        let mut route_weight_tiers = std::collections::BTreeMap::new();
        for name in &entry.selected_account_names {
            let Some(view) = replica.routing.codex_accounts.get(name) else {
                continue;
            };
            loaded = loaded.saturating_add(1);
            if view.status != KEY_STATUS_ACTIVE || view.routing_error.is_some() {
                continue;
            }
            let auth_json = replica
                .tokens
                .codex_auth
                .get(name)
                .map(|token| token.auth_json.as_ref())
                .unwrap_or("");
            let status = codex_account_status(replica.routing.codex_rate_limit.as_ref(), name);
            let cached_error_message =
                crate::postgres::codex_routing::codex_cached_error_message_for_status(
                    view.last_error.as_deref(),
                    view.last_refresh_at_ms,
                    view.auth_refresh_enabled,
                    auth_json,
                    status,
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
            limit_id,
        );
        let fill = self.take_fill_trace(&key.key_id);
        let candidate_count = routes.len() as u64;
        if loaded == selected {
            self.note_resolve_hit();
        } else {
            self.note_resolve_miss();
        }
        CodexRouteResolveReport {
            routes,
            timing: memory_codex_timing(self, candidate_count, elapsed_us(started), fill),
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
                    elapsed_us(started),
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
                    elapsed_us(started),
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
                    elapsed_us(started),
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
            if channel.status != KEY_STATUS_ACTIVE
                || channel.weight <= 0
                || channel.routing_error.is_some()
            {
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
            kiro_snapshot_timing: memory_kiro_timing(self, 0, 0, 0, 0, elapsed_us(started), None),
        }
    }

    /// Build a direct-account Codex route from the same account view and
    /// status snapshot used by key-based candidate resolution.
    pub fn direct_codex_route(&self, account_name: &str) -> Option<ProviderCodexRoute> {
        let replica = self.replica.load();
        let view = replica.routing.codex_accounts.get(account_name)?;
        if view.status != KEY_STATUS_ACTIVE || view.routing_error.is_some() {
            return None;
        }
        let token = replica
            .tokens
            .codex_auth
            .get(account_name)
            .filter(|token| !token.auth_json.trim().is_empty())?;
        let status = codex_account_status(replica.routing.codex_rate_limit.as_ref(), account_name);
        let cached_error_message =
            crate::postgres::codex_routing::codex_cached_error_message_for_status(
                view.last_error.as_deref(),
                view.last_refresh_at_ms,
                view.auth_refresh_enabled,
                &token.auth_json,
                status,
            );
        if cached_error_message
            .as_deref()
            .is_some_and(llm_access_core::store::is_terminal_codex_auth_error)
        {
            return None;
        }
        let mut route = build_codex_route_with_policy(
            view,
            None,
            RouteStrategy::Auto,
            &super::replica::KeyRoutePolicy::default(),
            cached_error_message,
        );
        route.auth_json = token.auth_json.to_string();
        let name = account_name.to_string();
        drop(replica);
        self.touch_tokens(llm_access_core::store::PROVIDER_CODEX, &[name]);
        Some(route)
    }

    /// Build a direct-account Kiro route and hydrate runtime-derived policy
    /// from the same replica snapshot.
    pub fn direct_kiro_route(&self, account_name: &str) -> Option<ProviderKiroRoute> {
        let replica = self.replica.load();
        let view = replica.routing.kiro_accounts.get(account_name)?;
        if view.routing_error.is_some() {
            return None;
        }
        let token = replica
            .tokens
            .kiro_auth
            .get(account_name)
            .filter(|token| !token.auth_json.trim().is_empty())?;
        let mut policy = super::replica::KeyRoutePolicy::default();
        super::stamp_key_runtime_policy(&mut policy, &replica.routing.runtime);
        let mut route = build_kiro_route_with_policy(view, None, RouteStrategy::Auto, &policy);
        route.auth_json = token.auth_json.to_string();
        let name = account_name.to_string();
        drop(replica);
        self.touch_tokens(llm_access_core::store::PROVIDER_KIRO, &[name]);
        Some(route)
    }
}

fn codex_account_status<'a>(
    status: Option<&'a llm_access_core::store::CodexRateLimitStatus>,
    account_name: &str,
) -> Option<&'a llm_access_core::store::CodexPublicAccountStatus> {
    status?
        .accounts
        .iter()
        .find(|status| status.name == account_name)
}

fn elapsed_us(started: Instant) -> u64 {
    started.elapsed().as_micros().min(u64::MAX as u128) as u64
}

fn build_kiro_route(key: &KeyDispatchEntry, view: &KiroRoutingEntry) -> ProviderKiroRoute {
    build_kiro_route_with_policy(
        view,
        key.account_group_id.clone(),
        key.route_strategy(),
        &key.policy,
    )
}

fn build_kiro_route_with_policy(
    view: &KiroRoutingEntry,
    account_group_id_at_event: Option<String>,
    route_strategy_at_event: RouteStrategy,
    policy: &super::replica::KeyRoutePolicy,
) -> ProviderKiroRoute {
    ProviderKiroRoute {
        account_name: view.account_name.clone(),
        account_group_id_at_event,
        route_strategy_at_event,
        auth_json: String::new(),
        pool_strategy: view.pool_strategy.clone(),
        profile_arn: view.profile_arn.clone(),
        api_region: view.api_region.clone(),
        upstream_headers_timeout_ms: policy.upstream_headers_timeout_ms,
        stream_idle_timeout_ms: policy.stream_idle_timeout_ms,
        rate_limit_cooldown_seconds: policy.rate_limit_cooldown_seconds,
        moderation_enabled: policy.moderation_enabled,
        request_validation_enabled: policy.request_validation_enabled,
        cache_estimation_enabled: policy.cache_estimation_enabled,
        zero_cache_debug_enabled: policy.zero_cache_debug_enabled,
        full_request_logging_enabled: policy.full_request_logging_enabled,
        policy_fallback_enabled: policy.policy_fallback_enabled,
        policy_fallback_model: policy.policy_fallback_model.clone(),
        remote_media_resolution_enabled: policy.remote_media_resolution_enabled,
        latency_routing_enabled: policy.latency_routing_enabled,
        thinking_guard_enabled: policy.thinking_guard_enabled,
        model_name_map_json: policy.model_name_map_json.clone(),
        model_group_preferred_account_names: policy.model_group_preferred_account_names.clone(),
        cache_kmodels_json: policy.cache_kmodels_json.clone(),
        cache_policy_json: policy.cache_policy_json.clone(),
        context_usage_min_request_tokens: policy.context_usage_min_request_tokens,
        compact_trigger_tokens: policy.compact_trigger_tokens,
        prefix_cache_mode: policy.prefix_cache_mode.clone(),
        prefix_cache_max_tokens: policy.prefix_cache_max_tokens,
        prefix_cache_entry_ttl_seconds: policy.prefix_cache_entry_ttl_seconds,
        conversation_anchor_max_entries: policy.conversation_anchor_max_entries,
        conversation_anchor_ttl_seconds: policy.conversation_anchor_ttl_seconds,
        billable_model_multipliers_json: policy.billable_model_multipliers_json.clone(),
        request_max_concurrency: policy.request_max_concurrency,
        request_min_start_interval_ms: policy.request_min_start_interval_ms,
        preferred_pool_strategy: policy.preferred_pool_strategy.clone(),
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
        status_refresh_interval_seconds: policy.status_refresh_interval_seconds,
        minimum_remaining_credits_before_block: view.minimum_remaining_credits_before_block,
        manual_usage_limit: view.manual_usage_limit,
    }
}

fn build_codex_route(
    key: &KeyDispatchEntry,
    view: &super::replica::CodexRoutingEntry,
    cached_error_message: Option<String>,
) -> ProviderCodexRoute {
    build_codex_route_with_policy(
        view,
        key.account_group_id.clone(),
        key.route_strategy(),
        &key.policy,
        cached_error_message,
    )
}

fn build_codex_route_with_policy(
    view: &super::replica::CodexRoutingEntry,
    account_group_id_at_event: Option<String>,
    route_strategy_at_event: RouteStrategy,
    policy: &super::replica::KeyRoutePolicy,
    cached_error_message: Option<String>,
) -> ProviderCodexRoute {
    ProviderCodexRoute {
        rpm_identity: view
            .account_id
            .clone()
            .unwrap_or_else(|| view.account_name.clone()),
        account_name: view.account_name.clone(),
        installation_id: view.installation_id.clone(),
        account_group_id_at_event,
        route_strategy_at_event,
        auth_json: String::new(),
        map_gpt53_codex_to_spark: view.map_gpt53_codex_to_spark,
        auth_refresh_enabled: view.auth_refresh_enabled,
        default_environment: view.default_environment.clone(),
        session_capacity: view.session_capacity,
        moderation_enabled: policy.moderation_enabled,
        codex_fast_enabled: policy.codex_fast_enabled,
        codex_fast_mode: policy.codex_fast_mode,
        codex_strict_session_rejection_enabled: policy.codex_strict_session_rejection_enabled,
        codex_image_generation_enabled: policy.codex_image_generation_enabled,
        codex_image_direct_generation_enabled: policy.codex_image_direct_generation_enabled,
        request_max_concurrency: policy.request_max_concurrency,
        request_min_start_interval_ms: policy.request_min_start_interval_ms,
        account_request_max_concurrency: view.request_max_concurrency,
        account_request_min_start_interval_ms: view.request_min_start_interval_ms,
        account_request_rpm_limit: view.request_rpm_limit,
        account_codex_fast_enabled: view.codex_fast_enabled,
        account_codex_image_generation_enabled: view.codex_image_generation_enabled,
        account_codex_image_generation_max_concurrency: view.codex_image_generation_max_concurrency,
        cached_error_message,
        proxy: view.proxy.clone(),
    }
}
