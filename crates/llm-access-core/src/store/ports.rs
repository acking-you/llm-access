//! Narrow control-plane ports for embeddable provider runtimes.
//!
//! The fat [`super::ControlStore`] and [`super::ProviderRouteStore`] traits
//! remain the product-host surface. Codex-only hosts should implement
//! [`Authenticator`], [`UsageRollupStore`], and [`CodexRouteSource`] instead of
//! the Kiro/admin methods.
//!
//! Existing fat-trait implementations automatically satisfy the narrow ports
//! through blanket impls. Request-path Valkey/Redis caching is not a port: it
//! is an optional read-through adapter inside the official Postgres store.

use async_trait::async_trait;

use super::{
    anthropic_upstream::{ProviderAnthropicUpstreamResolution, ProviderAnthropicUpstreamRoute},
    kiro_account::AdminKiroStatusCacheUpdate,
    routes::{
        AuthenticatedKey, ProviderCodexAuthUpdate, ProviderCodexRoute, ProviderKiroAuthUpdate,
        ProviderKiroRoute,
    },
    ControlStore, ProviderRouteStore,
};
use crate::usage::UsageEvent;

/// Bearer-secret authentication used on the provider hot path.
#[async_trait]
pub trait Authenticator: Send + Sync {
    /// Authenticate a bearer secret by hashing it and loading the key state.
    async fn authenticate_bearer_secret(
        &self,
        secret: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>>;
}

/// Durable key/account usage counters that enforce quota after an event is
/// accepted.
#[async_trait]
pub trait UsageRollupStore: Send + Sync {
    /// Increment usage counters for a key after a usage event is accepted.
    async fn apply_usage_rollup(&self, event: &UsageEvent) -> anyhow::Result<()>;

    /// Increment usage counters for one owned usage event.
    async fn apply_usage_rollup_owned(&self, event: UsageEvent) -> anyhow::Result<()> {
        self.apply_usage_rollup(&event).await
    }
}

/// Codex account resolution and auth persistence used by Codex dispatch.
#[async_trait]
pub trait CodexRouteSource: Send + Sync {
    /// Resolve the Codex account to use for an authenticated key.
    async fn resolve_codex_route(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderCodexRoute>>;

    /// Resolve all Codex account candidates for one authenticated key.
    async fn resolve_codex_route_candidates(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ProviderCodexRoute>> {
        Ok(self.resolve_codex_route(key).await?.into_iter().collect())
    }

    /// Resolve Codex candidates ordered for an optional upstream quota limit.
    async fn resolve_codex_route_candidates_for_limit(
        &self,
        key: &AuthenticatedKey,
        _limit_id: Option<&str>,
    ) -> anyhow::Result<Vec<ProviderCodexRoute>> {
        self.resolve_codex_route_candidates(key).await
    }

    /// Reload one active Codex account route by account name.
    async fn resolve_codex_account_route(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<ProviderCodexRoute>>;

    /// Persist a refreshed Codex credential snapshot.
    async fn save_codex_auth_update(&self, update: ProviderCodexAuthUpdate) -> anyhow::Result<()>;

    /// Enable or disable automatic Codex auth refresh for one account.
    async fn set_codex_account_auto_refresh_enabled(
        &self,
        _account_name: &str,
        _enabled: bool,
        _updated_at_ms: i64,
    ) -> anyhow::Result<()> {
        Ok(())
    }
}

/// Kiro account resolution, Anthropic-pool routing, and auth persistence.
#[async_trait]
pub trait KiroRouteSource: Send + Sync {
    /// Resolve the Kiro account to use for an authenticated key.
    async fn resolve_kiro_route(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderKiroRoute>>;

    /// Resolve all Kiro account candidates for one authenticated key.
    async fn resolve_kiro_route_candidates(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ProviderKiroRoute>> {
        Ok(self.resolve_kiro_route(key).await?.into_iter().collect())
    }

    /// Resolve all direct Anthropic upstream candidates for one Kiro key.
    async fn resolve_anthropic_upstream_route_candidates(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ProviderAnthropicUpstreamRoute>> {
        Ok(Vec::new())
    }

    /// Resolve the key-level direct Anthropic pool mode and candidates from a
    /// single consistent request snapshot.
    async fn resolve_anthropic_upstream_resolution(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<ProviderAnthropicUpstreamResolution> {
        let pool_mode = self.resolve_anthropic_upstream_pool_mode(key).await?;
        let routes = self
            .resolve_anthropic_upstream_route_candidates(key)
            .await?;
        Ok(ProviderAnthropicUpstreamResolution {
            pool_mode,
            model_channel_preferences: std::collections::BTreeMap::new(),
            routes,
        })
    }

    /// Resolve only the per-key direct Anthropic pool mode.
    async fn resolve_anthropic_upstream_pool_mode(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<String> {
        Ok(super::default_anthropic_upstream_pool_mode())
    }

    /// Reload one active Kiro account route by account name.
    async fn resolve_kiro_account_route(
        &self,
        _account_name: &str,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        Ok(None)
    }

    /// Persist a refreshed Kiro credential snapshot.
    async fn save_kiro_auth_update(&self, update: ProviderKiroAuthUpdate) -> anyhow::Result<()>;

    /// Persist a hot-path Kiro account quota-exhausted marker.
    async fn mark_kiro_account_quota_exhausted(
        &self,
        _account_name: &str,
        _error_message: &str,
        _checked_at_ms: i64,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Persist a Kiro account status-cache update produced on the hot path.
    async fn save_kiro_status_cache_update(
        &self,
        _update: AdminKiroStatusCacheUpdate,
    ) -> anyhow::Result<()> {
        Ok(())
    }
}

/// Codex-only control-plane bundle: auth, quota rollup, and Codex routing.
///
/// Custom stores implement the three supertraits. They do not implement
/// [`KiroRouteSource`] or the product admin/public traits. Valkey request
/// cache, journal, and DuckDB are optional adapters around these ports, not
/// members of this bundle.
pub trait CodexControlStore: Authenticator + UsageRollupStore + CodexRouteSource {}

impl<T> CodexControlStore for T where T: Authenticator + UsageRollupStore + CodexRouteSource {}

#[async_trait]
impl<T> Authenticator for T
where
    T: ControlStore + ?Sized,
{
    async fn authenticate_bearer_secret(
        &self,
        secret: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        ControlStore::authenticate_bearer_secret(self, secret).await
    }
}

#[async_trait]
impl<T> UsageRollupStore for T
where
    T: ControlStore + ?Sized,
{
    async fn apply_usage_rollup(&self, event: &UsageEvent) -> anyhow::Result<()> {
        ControlStore::apply_usage_rollup(self, event).await
    }

    async fn apply_usage_rollup_owned(&self, event: UsageEvent) -> anyhow::Result<()> {
        ControlStore::apply_usage_rollup_owned(self, event).await
    }
}

#[async_trait]
impl<T> CodexRouteSource for T
where
    T: ProviderRouteStore + ?Sized,
{
    async fn resolve_codex_route(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderCodexRoute>> {
        ProviderRouteStore::resolve_codex_route(self, key).await
    }

    async fn resolve_codex_route_candidates(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ProviderCodexRoute>> {
        ProviderRouteStore::resolve_codex_route_candidates(self, key).await
    }

    async fn resolve_codex_route_candidates_for_limit(
        &self,
        key: &AuthenticatedKey,
        limit_id: Option<&str>,
    ) -> anyhow::Result<Vec<ProviderCodexRoute>> {
        ProviderRouteStore::resolve_codex_route_candidates_for_limit(self, key, limit_id).await
    }

    async fn resolve_codex_account_route(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<ProviderCodexRoute>> {
        ProviderRouteStore::resolve_codex_account_route(self, account_name).await
    }

    async fn save_codex_auth_update(&self, update: ProviderCodexAuthUpdate) -> anyhow::Result<()> {
        ProviderRouteStore::save_codex_auth_update(self, update).await
    }

    async fn set_codex_account_auto_refresh_enabled(
        &self,
        account_name: &str,
        enabled: bool,
        updated_at_ms: i64,
    ) -> anyhow::Result<()> {
        ProviderRouteStore::set_codex_account_auto_refresh_enabled(
            self,
            account_name,
            enabled,
            updated_at_ms,
        )
        .await
    }
}

#[async_trait]
impl<T> KiroRouteSource for T
where
    T: ProviderRouteStore + ?Sized,
{
    async fn resolve_kiro_route(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        ProviderRouteStore::resolve_kiro_route(self, key).await
    }

    async fn resolve_kiro_route_candidates(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ProviderKiroRoute>> {
        ProviderRouteStore::resolve_kiro_route_candidates(self, key).await
    }

    async fn resolve_anthropic_upstream_route_candidates(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ProviderAnthropicUpstreamRoute>> {
        ProviderRouteStore::resolve_anthropic_upstream_route_candidates(self, key).await
    }

    async fn resolve_anthropic_upstream_resolution(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<ProviderAnthropicUpstreamResolution> {
        ProviderRouteStore::resolve_anthropic_upstream_resolution(self, key).await
    }

    async fn resolve_anthropic_upstream_pool_mode(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<String> {
        ProviderRouteStore::resolve_anthropic_upstream_pool_mode(self, key).await
    }

    async fn resolve_kiro_account_route(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        ProviderRouteStore::resolve_kiro_account_route(self, account_name).await
    }

    async fn save_kiro_auth_update(&self, update: ProviderKiroAuthUpdate) -> anyhow::Result<()> {
        ProviderRouteStore::save_kiro_auth_update(self, update).await
    }

    async fn mark_kiro_account_quota_exhausted(
        &self,
        account_name: &str,
        error_message: &str,
        checked_at_ms: i64,
    ) -> anyhow::Result<()> {
        ProviderRouteStore::mark_kiro_account_quota_exhausted(
            self,
            account_name,
            error_message,
            checked_at_ms,
        )
        .await
    }

    async fn save_kiro_status_cache_update(
        &self,
        update: AdminKiroStatusCacheUpdate,
    ) -> anyhow::Result<()> {
        ProviderRouteStore::save_kiro_status_cache_update(self, update).await
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Authenticator, CodexControlStore, CodexRouteSource, KiroRouteSource, UsageRollupStore,
    };
    use crate::store::{EmptyCodexControlStore, EmptyProviderRouteStore, ProviderRouteStore};

    fn assert_codex_control<T: CodexControlStore>() {}

    fn assert_route_source<T: CodexRouteSource + KiroRouteSource + ProviderRouteStore>() {}

    #[test]
    fn fat_provider_route_store_is_both_route_sources() {
        assert_route_source::<EmptyProviderRouteStore>();
    }

    #[test]
    fn codex_only_store_does_not_require_kiro_or_fat_route_store() {
        assert_codex_control::<EmptyCodexControlStore>();
        let _: &dyn Authenticator = &EmptyCodexControlStore;
        let _: &dyn UsageRollupStore = &EmptyCodexControlStore;
        let _: &dyn CodexRouteSource = &EmptyCodexControlStore;
    }
}
