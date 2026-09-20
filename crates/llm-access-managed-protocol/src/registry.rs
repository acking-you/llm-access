//! Model policy supplied by the owning data plane.
use std::{collections::BTreeMap, sync::Arc};

use llm_access_core::store::ManagedAccountProvider;

use crate::provider::{ManagedRequestContext, Provider};

/// One explicitly authorized provider/model hop, tried after the current pool.
#[derive(Clone)]
pub struct FallbackRoute {
    pub provider: Arc<dyn Provider>,
    pub model: String,
}

/// Model discovery and transport selection owned by one data plane.
pub trait ProviderRegistry: Send + Sync {
    /// Optional data-plane default for clients that do not select a model.
    fn default_model(&self) -> Option<&'static str> {
        None
    }
    fn provider(&self, name: &str) -> Option<Arc<dyn Provider>>;
    fn all_supported_models(&self) -> Vec<(String, String)>;
    fn provider_for_model(&self, model: &str) -> Option<Arc<dyn Provider>>;
    fn provider_for_request(
        &self,
        model: &str,
        _managed: Option<&ManagedRequestContext>,
        _session: &str,
    ) -> Option<Arc<dyn Provider>> {
        self.provider_for_model(model)
    }
    fn fallback_routes(
        &self,
        _model: &str,
        _current: &str,
        _managed: &ManagedRequestContext,
    ) -> Vec<FallbackRoute> {
        Vec::new()
    }
    fn catalog_model_id(
        &self,
        _upstream: ManagedAccountProvider,
        model: &str,
        _effort: Option<&str>,
    ) -> Option<String> {
        Some(normalize_incoming_model(model))
    }
    fn wire_model(&self, _provider: &str, model: &str) -> String {
        model.to_string()
    }
    fn advertised_surface_model(&self, _provider: &str, model: &str) -> String {
        model.to_string()
    }
    /// Enforce provider-specific discovery policy on persisted catalogs too.
    fn advertise_model(&self, _provider: &str, _model: &str) -> bool {
        true
    }
    fn catalog_model(&self, id: &str, provider: &str) -> serde_json::Value {
        serde_json::json!({"id":id,"model":id,"object":"model","created":0,"owned_by":provider,"api_backend":"responses"})
    }
    fn client_type(&self, _provider: &str, _model: &str) -> Option<String> {
        None
    }
    fn unknown_model_message(&self) -> String {
        let mut grouped: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (model, provider) in self.all_supported_models() {
            grouped.entry(provider).or_default().push(model);
        }
        format!(
            "Supported: {}.",
            grouped
                .into_iter()
                .map(|(provider, models)| format!("{provider}: {}", models.join(", ")))
                .collect::<Vec<_>>()
                .join("; ")
        )
    }
}
/// Strip the model-list-only context-window hint.
pub fn normalize_incoming_model(model: &str) -> String {
    let suffix = "[1m]";
    if model.len() >= suffix.len() && model.to_ascii_lowercase().ends_with(suffix) {
        return model[..model.len() - suffix.len()].to_string();
    }
    model.to_string()
}
