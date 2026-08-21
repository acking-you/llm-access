//! Builder that turns a Codex control store into an Axum `Router`.

use std::sync::Arc;

use axum::Router;
use llm_access_core::store::{
    Authenticator, CodexControlStore, CodexRouteSource, NoopUsageEventSink, UsageEventSink,
    UsageRollupStore,
};

use crate::{
    adapters::{CodexControlAdapter, CodexRouteAdapter},
    provider::ProviderState,
    routes::codex_provider_router,
};

/// Embeddable Codex proxy stack.
pub struct ProxyStack {
    state: ProviderState,
}

impl ProxyStack {
    /// Start a builder for a Codex-only proxy.
    pub fn builder() -> ProxyStackBuilder {
        ProxyStackBuilder::default()
    }

    /// Provider state used by the embedded router.
    pub fn state(&self) -> ProviderState {
        self.state.clone()
    }

    /// Mount Codex provider routes onto a new Axum router.
    pub fn into_router(self) -> Router {
        codex_provider_router(self.state)
    }
}

/// Builder for [`ProxyStack`].
#[derive(Default)]
pub struct ProxyStackBuilder {
    control: Option<Arc<dyn llm_access_core::store::ControlStore>>,
    routes: Option<Arc<dyn llm_access_core::store::ProviderRouteStore>>,
}

impl ProxyStackBuilder {
    /// Use one Codex-only store for auth, routing, and quota rollup.
    pub fn store<S>(mut self, store: Arc<S>) -> Self
    where
        S: CodexControlStore + 'static,
    {
        let sink: Arc<dyn UsageEventSink> = Arc::new(NoopUsageEventSink);
        self.control = Some(Arc::new(CodexControlAdapter::new(Arc::clone(&store), sink)));
        self.routes = Some(Arc::new(CodexRouteAdapter::new(store)));
        self
    }

    /// Use one Codex-only store plus an explicit usage-event sink.
    pub fn store_with_usage<S>(mut self, store: Arc<S>, usage_sink: Arc<dyn UsageEventSink>) -> Self
    where
        S: CodexControlStore + 'static,
    {
        self.control = Some(Arc::new(CodexControlAdapter::new(Arc::clone(&store), usage_sink)));
        self.routes = Some(Arc::new(CodexRouteAdapter::new(store)));
        self
    }

    /// Override the control adapter with a custom [`Authenticator`] + rollup.
    pub fn control<S>(mut self, store: Arc<S>, usage_sink: Arc<dyn UsageEventSink>) -> Self
    where
        S: Authenticator + UsageRollupStore + 'static,
    {
        self.control = Some(Arc::new(CodexControlAdapter::new(store, usage_sink)));
        self
    }

    /// Override the Codex route source.
    pub fn routes<S>(mut self, store: Arc<S>) -> Self
    where
        S: CodexRouteSource + 'static,
    {
        self.routes = Some(Arc::new(CodexRouteAdapter::new(store)));
        self
    }

    /// Build the proxy stack.
    pub fn build(self) -> anyhow::Result<ProxyStack> {
        let control = self
            .control
            .ok_or_else(|| anyhow::anyhow!("proxy stack is missing a control store"))?;
        let routes = self
            .routes
            .ok_or_else(|| anyhow::anyhow!("proxy stack is missing a Codex route store"))?;
        Ok(ProxyStack {
            state: ProviderState::new(control, routes),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use llm_access_core::store::EmptyCodexControlStore;

    use super::ProxyStack;

    #[test]
    fn builds_codex_router_from_empty_store() {
        let stack = ProxyStack::builder()
            .store(Arc::new(EmptyCodexControlStore))
            .build()
            .expect("proxy stack should build");
        let _router = stack.into_router();
    }
}
