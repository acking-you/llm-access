//! Antigravity-only model routing.
use std::sync::Arc;

use llm_access_core::store::ManagedAccountProvider;
use llm_access_managed_protocol::{
    provider::Provider,
    registry::{ProviderRegistry, normalize_incoming_model},
};
/// Registry containing only the Cloud Code provider.
pub struct Registry {
    provider: Arc<dyn Provider>,
}
impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}
impl Registry {
    pub fn new() -> Self {
        Self {
            provider: Arc::new(crate::AntigravityProvider::new()),
        }
    }
}
impl ProviderRegistry for Registry {
    fn provider(&self, name: &str) -> Option<Arc<dyn Provider>> {
        (name == "antigravity").then(|| self.provider.clone())
    }
    fn all_supported_models(&self) -> Vec<(String, String)> {
        self.provider
            .supported_models()
            .into_iter()
            .map(|id| (id, "antigravity".into()))
            .collect()
    }
    fn provider_for_model(&self, model: &str) -> Option<Arc<dyn Provider>> {
        let model = normalize_incoming_model(model);
        let model = model.strip_prefix("antigravity:").unwrap_or(&model);
        let model = model.strip_prefix("models/").unwrap_or(model);
        model.starts_with("gemini-").then(|| self.provider.clone())
    }
    fn provider_for_request(
        &self,
        model: &str,
        managed: Option<&llm_access_managed_protocol::provider::ManagedRequestContext>,
        _session: &str,
    ) -> Option<Arc<dyn Provider>> {
        self.provider_for_model(model).or_else(|| {
            managed
                .filter(|ctx| ctx.has_advertised_model(ManagedAccountProvider::Antigravity))
                .map(|_| self.provider.clone())
        })
    }
    fn wire_model(&self, _provider: &str, model: &str) -> String {
        model
            .strip_prefix("antigravity:")
            .unwrap_or(model)
            .strip_prefix("models/")
            .unwrap_or(model.strip_prefix("antigravity:").unwrap_or(model))
            .to_string()
    }
    fn catalog_model_id(
        &self,
        upstream: ManagedAccountProvider,
        model: &str,
        _effort: Option<&str>,
    ) -> Option<String> {
        (upstream == ManagedAccountProvider::Antigravity)
            .then(|| self.wire_model("antigravity", &normalize_incoming_model(model)))
    }
    fn catalog_model(&self, id: &str, provider: &str) -> serde_json::Value {
        serde_json::json!({"id":id,"model":id,"object":"model","created":0,"owned_by":provider,"api_backend":"responses","supports_tool_use":true,"supports_backend_search":true})
    }
}
