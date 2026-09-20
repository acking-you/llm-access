//! Model catalog endpoint.

use std::sync::Arc;

use axum::{
    Json,
    extract::{Extension, State},
    http::StatusCode,
    response::Response,
};
use serde_json::{Value, json};

use super::AppState;
use crate::{
    anthropic::json_error,
    provider::Provider,
    registry::{ProviderRegistry, normalize_incoming_model},
};

pub(super) struct ModelRoute {
    pub(super) model: String,
    pub(super) provider: Arc<dyn Provider>,
    pub(super) fallback: Vec<crate::registry::FallbackRoute>,
}

pub(super) struct ModelRouteError {
    pub(super) response: Box<Response>,
    pub(super) model: Option<String>,
    pub(super) monitor_message: String,
}

pub(super) fn resolve_model_route(
    registry: &dyn ProviderRegistry,
    model: Option<&str>,
    managed: Option<&crate::provider::ManagedRequestContext>,
    session_id: &str,
) -> Result<ModelRoute, ModelRouteError> {
    let Some(model) = model.or_else(|| registry.default_model()) else {
        return Err(ModelRouteError {
            response: Box::new(json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                format!("Missing \"model\" in request body. {}", registry.unknown_model_message()),
            )),
            model: None,
            monitor_message: "Missing model".to_string(),
        });
    };
    let model = normalize_incoming_model(model);
    let Some(provider) = registry.provider_for_request(&model, managed, session_id) else {
        return Err(ModelRouteError {
            response: Box::new(json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                format!("Unknown model \"{model}\". {}", registry.unknown_model_message()),
            )),
            monitor_message: format!("Unknown model: {model}"),
            model: Some(model),
        });
    };
    let fallback = managed
        .map(|managed| registry.fallback_routes(&model, provider.name(), managed))
        .unwrap_or_default();
    let model = registry.wire_model(provider.name(), &model);
    Ok(ModelRoute {
        model,
        provider,
        fallback,
    })
}

/// Anthropic/OpenAI-compatible model list.
///
/// Prefer a union of Cursor's live `GetUsableModels` catalog (when auth is
/// available) and the registry so Cursor/Grok ids stay discoverable.
///
/// Cursor fable-family ids are rewritten through [`anthropic_list_model_id`] so
/// Claude Code sees a `[1m]` marker (1M context) on this surface.
pub fn parse_advertised_models(raw: &str) -> Option<Vec<String>> {
    let mut seen = std::collections::BTreeSet::new();
    let models: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|model| !model.is_empty())
        .filter_map(|model| {
            let model = model.to_string();
            seen.insert(model.clone()).then_some(model)
        })
        .collect();
    (!models.is_empty()).then_some(models)
}

fn configured_advertised_models() -> Option<Vec<String>> {
    std::env::var("CCP_ADVERTISED_MODELS")
        .ok()
        .and_then(|raw| parse_advertised_models(&raw))
}

pub(super) async fn handler_models(
    State(state): State<Arc<AppState>>,
    managed: Option<Extension<crate::provider::ManagedModelCatalog>>,
) -> Json<serde_json::Value> {
    // A Claude-only deployment can expose a small, verified picker surface
    // while retaining the proxy's full internal routing catalog.
    if let Some(models) = configured_advertised_models() {
        let data: Vec<Value> = models
            .into_iter()
            .filter_map(|id| {
                let provider = state.registry.provider_for_model(&id)?;
                let surface = state
                    .registry
                    .advertised_surface_model(provider.name(), &id);
                Some(state.registry.catalog_model(&surface, provider.name()))
            })
            .collect();
        return model_list(state.registry.as_ref(), data);
    }

    let mut seen = std::collections::BTreeSet::new();
    let mut data: Vec<Value> = Vec::new();

    let push = |data: &mut Vec<Value>,
                seen: &mut std::collections::BTreeSet<String>,
                id: String,
                owned_by: &str| {
        if seen.insert(id.clone()) {
            data.push(state.registry.catalog_model(&id, owned_by));
        }
    };

    for (id, provider) in state.registry.all_supported_models() {
        let surface = state.registry.advertised_surface_model(&provider, &id);
        push(&mut data, &mut seen, surface, &provider);
    }

    if let Some(Extension(managed)) = managed {
        for (id, provider) in managed.models.iter() {
            if state.registry.provider(provider).is_none()
                || !state.registry.advertise_model(provider, id)
            {
                continue;
            }
            let surface = state.registry.advertised_surface_model(provider, id);
            push(&mut data, &mut seen, surface, provider);
        }
    }

    model_list(state.registry.as_ref(), data)
}

fn model_list(registry: &dyn ProviderRegistry, mut data: Vec<Value>) -> Json<Value> {
    let default = registry.default_model().filter(|id| {
        if let Some(index) = data.iter().position(|entry| entry["id"] == *id) {
            data[..=index].rotate_right(1);
            true
        } else {
            false
        }
    });
    let mut response = json!({"object": "list", "data": data});
    if let Some(default) = default {
        response["default_model"] = json!(default);
    }
    Json(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct NoDefault;
    impl ProviderRegistry for NoDefault {
        fn provider(&self, _: &str) -> Option<Arc<dyn Provider>> {
            None
        }
        fn all_supported_models(&self) -> Vec<(String, String)> {
            vec![]
        }
        fn provider_for_model(&self, _: &str) -> Option<Arc<dyn Provider>> {
            None
        }
    }

    #[test]
    fn registries_without_a_default_still_require_an_explicit_model() {
        let error = resolve_model_route(&NoDefault, None, None, "")
            .err()
            .unwrap();
        assert_eq!(error.response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(error.monitor_message, "Missing model");
        let entries = vec![json!({"id":"b"}), json!({"id":"a"})];
        let catalog = model_list(&NoDefault, entries.clone()).0;
        assert_eq!(catalog, json!({"object":"list", "data":entries}));
    }
}
