//! Adapters that let a Codex-only store satisfy the fat product traits.

use std::sync::Arc;

use async_trait::async_trait;
use llm_access_core::{
    store::{
        AuthenticatedKey, Authenticator, CodexRouteSource, ControlStore,
        ProviderAnthropicUpstreamRoute, ProviderCodexAuthUpdate, ProviderCodexRoute,
        ProviderKiroAuthUpdate, ProviderKiroRoute, ProviderRouteStore, UsageEventSink,
        UsageRollupStore,
    },
    usage::UsageEvent,
};

/// Wrap a Codex control store so the existing provider runtime can use it.
#[derive(Clone)]
pub struct CodexControlAdapter<S> {
    inner: Arc<S>,
    usage_sink: Arc<dyn UsageEventSink>,
}

impl<S> CodexControlAdapter<S>
where
    S: Authenticator + UsageRollupStore + Send + Sync + 'static,
{
    /// Bind quota rollup and usage-event persistence for one Codex store.
    pub fn new(inner: Arc<S>, usage_sink: Arc<dyn UsageEventSink>) -> Self {
        Self {
            inner,
            usage_sink,
        }
    }
}

#[async_trait]
impl<S> ControlStore for CodexControlAdapter<S>
where
    S: Authenticator + UsageRollupStore + Send + Sync,
{
    async fn authenticate_bearer_secret(
        &self,
        secret: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        Authenticator::authenticate_bearer_secret(self.inner.as_ref(), secret).await
    }

    async fn apply_usage_rollup(&self, event: &UsageEvent) -> anyhow::Result<()> {
        UsageRollupStore::apply_usage_rollup(self.inner.as_ref(), event).await?;
        self.usage_sink.append_usage_event(event).await
    }

    async fn apply_usage_rollup_owned(&self, event: UsageEvent) -> anyhow::Result<()> {
        UsageRollupStore::apply_usage_rollup(self.inner.as_ref(), &event).await?;
        self.usage_sink.append_usage_events_owned(vec![event]).await
    }

    async fn record_codex_image_key_usage(
        &self,
        _key_id: &str,
        _usage_tokens: Option<u64>,
        _used_at_ms: i64,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    async fn record_anthropic_upstream_channel_usage(
        &self,
        _channel_name: &str,
        _delta: llm_access_core::store::AnthropicUpstreamChannelUsageDelta,
    ) -> anyhow::Result<()> {
        Ok(())
    }
}

/// Wrap a Codex route source so Kiro methods stay unimplemented no-ops.
#[derive(Clone)]
pub struct CodexRouteAdapter<S> {
    inner: Arc<S>,
}

impl<S> CodexRouteAdapter<S>
where
    S: CodexRouteSource + Send + Sync + 'static,
{
    /// Adapt one Codex-only route source to the fat provider route store.
    pub fn new(inner: Arc<S>) -> Self {
        Self {
            inner,
        }
    }
}

#[async_trait]
impl<S> ProviderRouteStore for CodexRouteAdapter<S>
where
    S: CodexRouteSource + Send + Sync,
{
    async fn resolve_codex_route(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderCodexRoute>> {
        CodexRouteSource::resolve_codex_route(self.inner.as_ref(), key).await
    }

    async fn resolve_codex_route_candidates(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ProviderCodexRoute>> {
        CodexRouteSource::resolve_codex_route_candidates(self.inner.as_ref(), key).await
    }

    async fn resolve_codex_route_candidates_for_limit(
        &self,
        key: &AuthenticatedKey,
        limit_id: Option<&str>,
    ) -> anyhow::Result<Vec<ProviderCodexRoute>> {
        CodexRouteSource::resolve_codex_route_candidates_for_limit(
            self.inner.as_ref(),
            key,
            limit_id,
        )
        .await
    }

    async fn resolve_codex_account_route(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<ProviderCodexRoute>> {
        CodexRouteSource::resolve_codex_account_route(self.inner.as_ref(), account_name).await
    }

    async fn resolve_kiro_route(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        Ok(None)
    }

    async fn save_kiro_auth_update(&self, _update: ProviderKiroAuthUpdate) -> anyhow::Result<()> {
        Ok(())
    }

    async fn save_codex_auth_update(&self, update: ProviderCodexAuthUpdate) -> anyhow::Result<()> {
        CodexRouteSource::save_codex_auth_update(self.inner.as_ref(), update).await
    }

    async fn set_codex_account_auto_refresh_enabled(
        &self,
        account_name: &str,
        enabled: bool,
        updated_at_ms: i64,
    ) -> anyhow::Result<()> {
        CodexRouteSource::set_codex_account_auto_refresh_enabled(
            self.inner.as_ref(),
            account_name,
            enabled,
            updated_at_ms,
        )
        .await
    }

    async fn resolve_anthropic_upstream_route_candidates(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ProviderAnthropicUpstreamRoute>> {
        Ok(Vec::new())
    }
}
