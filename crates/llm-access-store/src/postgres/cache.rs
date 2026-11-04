//! Request-path cache lookups that are not snapshots or account views:
//! runtime proxy configs, authenticated keys, Codex rate-limit status,
//! account auth JSON, and generation-based invalidation.
//!
//! Snapshot and account-view loading live in `cache_snapshots` /
//! `cache_account_views`. The full request scheduling pipeline is documented
//! on `llm_access::provider::route_selection`.
//!
//! ```text
//! dispatch generation  GET {prefix}:gen:dispatch:{provider}
//!         │
//!         ├─ snapshot (per key)     cache_snapshots.rs
//!         │     hit if generation matches
//!         │     miss → singleflight rebuild + pipeline SET
//!         │     waiter fail → SQL ≤10 schedulable names
//!         │
//!         └─ account views (per name)  cache_account_views.rs
//!               MGET generation-matched views
//!               miss ≥16 → fill-all for this generation
//!               miss <16 → fill missing names
//!               waiter fail / incomplete → SQL ≤10
//! ```

use std::{collections::BTreeMap, time::Instant};

use llm_access_core::store::{
    self as core_store, AdminKiroStatusCacheUpdate, AdminProxyBinding, AdminProxyConfig,
    AuthenticatedKey, CodexRateLimitStatus,
};

use super::{
    cache_convert::{authenticated_key_from_cached, cached_authenticated_key_from_value},
    CachedCodexRateLimitStatus, PostgresControlRepository, CODEX_STATUS_CACHE_TTL,
};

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
                    error = ?err,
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
                error = ?err,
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
                    error = ?err,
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
                error = ?err,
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
                    error = ?err,
                    "request cache auth read failed; falling back to postgres"
                );
            },
        }
        self.load_authenticated_key_fresh_and_cache(key_hash).await
    }

    /// Bypass a possibly stale bearer lookup, read Postgres, then refresh the
    /// positive/negative cache entry. Local dispatch uses this after a Valkey
    /// slice miss or monotonic-merge rejection.
    pub(super) async fn load_authenticated_key_fresh_and_cache(
        &self,
        key_hash: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        let key = self.load_authenticated_key_by_hash(key_hash).await?;
        let Some(cache) = self.request_cache.as_ref() else {
            return Ok(key);
        };
        let cache_key = cache.auth_key(key_hash);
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
                error = ?err,
                "request cache auth write failed"
            );
        }
        Ok(key)
    }

    pub(super) async fn invalidate_authenticated_key_cache_by_ids(&self, key_ids: &[String]) {
        if key_ids.is_empty() {
            return;
        }
        if self.request_cache.is_none() {
            return;
        }
        let key_hashes = match self.load_key_hashes_by_ids(key_ids).await {
            Ok(value) => value,
            Err(err) => {
                tracing::warn!(error = ?err, "failed to load key hashes for auth-cache invalidation");
                return;
            },
        };
        self.invalidate_authenticated_key_cache_by_hashes(
            &key_hashes.into_values().collect::<Vec<_>>(),
        )
        .await;
    }

    /// Invalidate known bearer hashes without re-reading rows that may have
    /// already been deleted from Postgres.
    pub(super) async fn invalidate_authenticated_key_cache_by_hashes(&self, key_hashes: &[String]) {
        if key_hashes.is_empty() {
            return;
        }
        let Some(cache) = self.request_cache.as_ref() else {
            return;
        };
        let cache_keys = key_hashes
            .iter()
            .map(|key_hash| cache.auth_key(key_hash))
            .collect::<Vec<_>>();
        let cache_key_refs = cache_keys.iter().map(String::as_str).collect::<Vec<_>>();
        if let Err(err) = cache.delete_many(cache_key_refs).await {
            tracing::warn!(error = ?err, "failed to invalidate auth cache keys");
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
                error = ?err,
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
                error = ?err,
                "failed to invalidate account cache entries"
            );
        }
        if let Err(err) = cache.remove_token_dirty(provider, account_name).await {
            tracing::warn!(
                provider,
                account_name,
                error = ?err,
                "failed to remove token-dirty zset member"
            );
        }
    }

    /// SET `{prefix}:acct:auth` and ZADD `{prefix}:dispatch:token-dirty`.
    /// Member is `{provider}:{name}` so a name never stacks duplicate dirties.
    pub(super) async fn write_through_account_auth(
        &self,
        provider: &str,
        account_name: &str,
        auth_json: &str,
        updated_at_ms: i64,
    ) {
        let Some(cache) = self.request_cache.as_ref() else {
            return;
        };
        let cache_key = cache.account_auth_key(provider, account_name);
        let payload = crate::request_cache::CachedAccountAuth {
            auth_json: auth_json.to_string(),
            updated_at_ms,
        };
        if let Err(err) = cache
            .set_json(&cache_key, &payload, cache.account_auth_ttl(provider, account_name))
            .await
        {
            tracing::warn!(
                provider,
                account_name,
                error = ?err,
                "request cache account auth write-through failed"
            );
        }
        if let Err(err) = cache
            .note_token_dirty(provider, account_name, updated_at_ms)
            .await
        {
            tracing::warn!(
                provider,
                account_name,
                error = ?err,
                "request cache token-dirty zadd failed"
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
                    error = ?err,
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
                error = ?err,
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
            tracing::warn!(error = ?err, "failed to invalidate codex principal cache entries");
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
                    tracing::warn!(provider, error = ?err, "failed to list codex accounts for cache invalidation");
                    return;
                },
            },
            core_store::PROVIDER_KIRO => match self.list_kiro_route_candidate_rows().await {
                Ok(rows) => rows
                    .into_iter()
                    .map(|row| row.account_name)
                    .collect::<Vec<_>>(),
                Err(err) => {
                    tracing::warn!(provider, error = ?err, "failed to list kiro accounts for cache invalidation");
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
            tracing::warn!(provider, error = ?err, "failed to invalidate provider account view cache");
        }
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
                    error = ?err,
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
                error = ?err,
                "request cache codex principal write failed"
            );
        }
        Ok(account_name)
    }

    pub(super) async fn load_codex_account_auth_cached(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<crate::request_cache::CachedAccountAuth>> {
        self.load_account_auth_cached(core_store::PROVIDER_CODEX, account_name)
            .await
    }

    pub(super) async fn load_kiro_account_auth_cached(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<crate::request_cache::CachedAccountAuth>> {
        self.load_account_auth_cached(core_store::PROVIDER_KIRO, account_name)
            .await
    }

    async fn load_account_auth_cached(
        &self,
        provider: &str,
        account_name: &str,
    ) -> anyhow::Result<Option<crate::request_cache::CachedAccountAuth>> {
        let load_row =
            async {
                Ok(match provider {
                    core_store::PROVIDER_CODEX => self
                        .get_codex_account_row(account_name)
                        .await?
                        .map(|record| crate::request_cache::CachedAccountAuth {
                            auth_json: record.auth_json,
                            updated_at_ms: record.updated_at_ms,
                        }),
                    core_store::PROVIDER_KIRO => self
                        .get_kiro_account_row(account_name)
                        .await?
                        .map(|record| crate::request_cache::CachedAccountAuth {
                            auth_json: record.auth_json,
                            updated_at_ms: record.updated_at_ms,
                        }),
                    _ => None,
                })
            };
        let Some(cache) = self.request_cache.as_ref() else {
            return load_row.await;
        };
        let cache_key = cache.account_auth_key(provider, account_name);
        match cache
            .get_json::<crate::request_cache::CachedAccountAuth>(&cache_key)
            .await
        {
            Ok(Some(value)) => return Ok(Some(value)),
            Ok(None) => {},
            Err(err) => {
                tracing::warn!(
                    provider,
                    key = %cache_key,
                    error = ?err,
                    "request cache account auth read failed; falling back to postgres"
                );
            },
        }
        let auth = load_row.await?;
        if let Some(auth_ref) = auth.as_ref() {
            if let Err(err) = cache
                .set_json(&cache_key, auth_ref, cache.account_auth_ttl(provider, account_name))
                .await
            {
                tracing::warn!(
                    provider,
                    key = %cache_key,
                    error = ?err,
                    "request cache account auth write failed"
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
                        error = ?err,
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
                    error = ?err,
                    "request cache codex status write failed"
                );
            }
        }
        self.store_cached_codex_rate_limit_status(snapshot.clone())
            .await;
        Ok(snapshot)
    }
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

    use super::apply_kiro_status_update_to_cached_view;
    use crate::request_cache::CachedKiroAccountView;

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
            routing_error: Some("proxy configuration invalid".to_string()),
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
            upstream_current_usage: None,
            local_credit_usage: None,
            local_credit_missing_events: None,
            local_credit_history_complete: None,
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
        assert_eq!(view.routing_error, original.routing_error);
        assert_eq!(view.routing_identity, "user-from-status");
    }
}
