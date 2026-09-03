//! Model routing for the two protocol implementations retained by this crate.

use std::{collections::BTreeMap, sync::Arc};

use crate::provider::Provider;

/// Anthropic-style aliases served by Cursor.
pub const ANTHROPIC_STYLE_ALIASES: &[&str] = &[
    "haiku",
    "claude-haiku-4-5",
    "claude-haiku-4-5-20251001",
    "sonnet",
    "claude-sonnet-4-6",
    "claude-sonnet-5",
    "opus",
    "claude-opus-5",
    "claude-opus-5-thinking-high",
    "claude-opus-4-7",
    "claude-opus-4-8",
    "fable",
    "claude-fable-5",
];

/// Explicit prefixes that force the Cursor transport.
pub const CURSOR_PREFIXES: &[&str] = &["cursor:", "cursor-plan:", "cursor-ask:"];

/// Grok models implemented by the xAI transport.
pub(crate) const GROK_MODELS: &[&str] = &["grok-composer-2.5-fast", "grok-4.5", "grok-4.6"];

/// Provider registry used by the HTTP protocol surface.
pub struct Registry {
    models: BTreeMap<String, Vec<String>>,
    handlers: BTreeMap<String, Arc<dyn Provider>>,
}

impl Registry {
    /// Register both retained transports: Cursor and Grok.
    pub fn new() -> Self {
        let mut models = BTreeMap::new();
        models.insert("cursor".into(), build_cursor_models());
        models.insert(
            "grok".into(),
            GROK_MODELS
                .iter()
                .map(|model| (*model).to_string())
                .collect(),
        );

        let mut handlers = BTreeMap::new();
        handlers.insert(
            "cursor".into(),
            Arc::new(crate::providers::cursor::CursorProvider::new()) as Arc<dyn Provider>,
        );
        handlers.insert(
            "grok".into(),
            Arc::new(crate::providers::grok::GrokProvider::new()) as Arc<dyn Provider>,
        );
        Self {
            models,
            handlers,
        }
    }

    /// Return registered provider names.
    pub fn list_provider_names(&self) -> Vec<String> {
        self.handlers.keys().cloned().collect()
    }

    /// Look up one provider by canonical name.
    pub fn provider(&self, name: &str) -> Option<Arc<dyn Provider>> {
        self.handlers.get(name).cloned()
    }

    /// Return models exposed for one provider.
    pub fn supported_models_for(&self, provider: &str) -> Vec<String> {
        let mut models = self.models.get(provider).cloned().unwrap_or_default();
        if provider == "cursor" {
            for alias in ANTHROPIC_STYLE_ALIASES {
                if !models.iter().any(|value| value == alias) {
                    models.push((*alias).to_string());
                }
            }
        }
        models.sort_unstable();
        models
    }

    /// Return every advertised model with its provider owner.
    pub fn all_supported_models(&self) -> Vec<(String, String)> {
        self.handlers
            .keys()
            .flat_map(|provider| {
                self.supported_models_for(provider)
                    .into_iter()
                    .map(|model| (model, provider.clone()))
            })
            .collect()
    }

    /// Return models grouped by provider.
    pub fn grouped_models(&self) -> BTreeMap<String, Vec<String>> {
        self.handlers
            .keys()
            .map(|provider| (provider.clone(), self.supported_models_for(provider)))
            .collect()
    }

    /// Resolve a model to its request transport.
    ///
    /// Grok owns only its explicit model ids. Anthropic aliases and Cursor's
    /// live/static catalog route to Cursor; the two supported transports never
    /// compete for the same aliases.
    pub fn provider_for_model(&self, raw_model: &str) -> Option<Arc<dyn Provider>> {
        let normalized = normalize_incoming_model(raw_model);
        if self
            .models
            .get("grok")
            .is_some_and(|models| models.iter().any(|candidate| candidate == &normalized))
        {
            return self.handlers.get("grok").cloned();
        }
        if self.handlers.contains_key("cursor")
            && (is_anthropic_alias(&normalized)
                || is_cursor_model(&normalized)
                || is_unclaimed_cursor_catalog_id(&normalized))
        {
            return self.handlers.get("cursor").cloned();
        }
        None
    }

    /// Human-readable unknown-model diagnostic.
    pub fn unknown_model_message(&self) -> String {
        let parts = self
            .grouped_models()
            .into_iter()
            .map(|(provider, models)| format!("{provider}: {}", models.join(", ")))
            .collect::<Vec<_>>();
        format!("Supported: {}.", parts.join("; "))
    }
}

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}

/// Strip the model-list-only one-million-token suffix.
pub fn normalize_incoming_model(model: &str) -> String {
    let suffix = "[1m]";
    if model.len() >= suffix.len() && model.to_ascii_lowercase().ends_with(suffix) {
        return model[..model.len() - suffix.len()].to_string();
    }
    model.to_string()
}

/// Return whether `model` is an Anthropic compatibility alias.
pub fn is_anthropic_alias(model: &str) -> bool {
    ANTHROPIC_STYLE_ALIASES.contains(&model)
}

/// Return whether `model` explicitly belongs to Cursor.
pub fn is_cursor_model(model: &str) -> bool {
    crate::providers::cursor::model::CURSOR_LEGACY_MODELS.contains(&model)
        || CURSOR_PREFIXES
            .iter()
            .any(|prefix| model.starts_with(prefix))
}

fn is_unclaimed_cursor_catalog_id(model: &str) -> bool {
    if let Some(live) = crate::providers::cursor::model::cached_live_usable_models()
        && live.iter().any(|id| id == model)
    {
        return true;
    }
    crate::providers::cursor::model::resolve_cursor_model(model).is_ok()
}

fn build_cursor_models() -> Vec<String> {
    let mut models = crate::providers::cursor::model::CURSOR_LEGACY_MODELS
        .iter()
        .map(|model| (*model).to_string())
        .collect::<Vec<_>>();
    models.sort_unstable();
    models
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_model_trims_hint() {
        assert_eq!(normalize_incoming_model("gpt-5.4-fast[1m]"), "gpt-5.4-fast");
        assert_eq!(normalize_incoming_model("gpt-5.4-fast"), "gpt-5.4-fast");
    }

    #[test]
    fn registry_contains_only_cursor_and_grok() {
        let registry = Registry::new();
        assert_eq!(registry.list_provider_names(), vec!["cursor".to_string(), "grok".to_string()]);
        assert!(registry.provider("unknown").is_none());
    }

    #[test]
    fn aliases_and_catalog_models_route_to_cursor() {
        let registry = Registry::new();
        for model in
            ["claude-sonnet-5", "claude-fable-5-thinking-high[1m]", "cursor:gpt-5.5", "gpt-5.5"]
        {
            assert_eq!(registry.provider_for_model(model).expect(model).name(), "cursor");
        }
    }

    #[test]
    fn grok_models_route_to_grok() {
        let registry = Registry::new();
        assert_eq!(
            registry
                .provider_for_model("grok-composer-2.5-fast")
                .expect("grok model")
                .name(),
            "grok"
        );
    }
}
