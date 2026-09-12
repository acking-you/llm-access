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
    registry::{Registry, normalize_incoming_model},
};

pub(super) struct ModelRoute {
    pub(super) model: String,
    pub(super) provider: Arc<dyn Provider>,
    pub(super) fallback: Option<Arc<dyn Provider>>,
}

pub(super) struct ModelRouteError {
    pub(super) response: Box<Response>,
    pub(super) model: Option<String>,
    pub(super) monitor_message: String,
}

pub(super) fn resolve_model_route(
    registry: &Registry,
    model: Option<&str>,
    managed: Option<&crate::provider::ManagedCursorContext>,
    session_id: &str,
) -> Result<ModelRoute, ModelRouteError> {
    let Some(model) = model else {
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
    let fallback =
        managed.and_then(|managed| registry.failover_provider(&model, provider.name(), managed));
    let model = if provider.name() == "grok_bot" {
        model
            .strip_prefix("grok-bot:")
            .unwrap_or(&model)
            .to_string()
    } else if provider.name() == "grok" {
        model.strip_prefix("grok:").unwrap_or(&model).to_string()
    } else if provider.name() == "antigravity" {
        model
            .strip_prefix("antigravity:")
            .unwrap_or(&model)
            .to_string()
    } else {
        model
    };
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
pub(super) fn parse_advertised_models(raw: &str) -> Option<Vec<String>> {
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

pub(super) fn advertised_surface_model(id: &str, provider: &str) -> String {
    if provider == "cursor" {
        crate::providers::cursor::model::anthropic_list_model_id(id)
    } else {
        id.to_string()
    }
}

pub(super) async fn handler_models(
    State(state): State<Arc<AppState>>,
    managed: Option<Extension<crate::provider::ManagedModelCatalog>>,
) -> Json<serde_json::Value> {
    use crate::providers::cursor::model::{
        anthropic_list_model_id, cursor_anthropic_surface_models,
    };

    // A Claude-only deployment can expose a small, verified picker surface
    // while retaining the proxy's full internal routing catalog.
    if let Some(models) = configured_advertised_models() {
        let data: Vec<Value> = models
            .into_iter()
            .map(|id| {
                let provider = state
                    .registry
                    .provider_for_model(&id)
                    .map(|provider| provider.name().to_string())
                    .unwrap_or_else(|| "configured".to_string());
                let surface = advertised_surface_model(&id, &provider);
                crate::openai::catalog_model(&surface, &provider)
            })
            .collect();
        return Json(json!({
            "object": "list",
            "data": data,
        }));
    }

    let mut seen = std::collections::BTreeSet::new();
    let mut data: Vec<Value> = Vec::new();

    let push = |data: &mut Vec<Value>,
                seen: &mut std::collections::BTreeSet<String>,
                id: String,
                owned_by: &str| {
        if seen.insert(id.clone()) {
            data.push(crate::openai::catalog_model(&id, owned_by));
        }
    };

    for (id, provider) in state.registry.all_supported_models() {
        let surface = if provider == "cursor" { anthropic_list_model_id(&id) } else { id };
        push(&mut data, &mut seen, surface, &provider);
    }

    if let Some(Extension(managed)) = managed {
        for (id, provider) in managed.models.iter() {
            let surface = advertised_surface_model(id, provider);
            push(&mut data, &mut seen, surface, provider);
        }
    }

    if data.is_empty() {
        for id in cursor_anthropic_surface_models() {
            push(&mut data, &mut seen, id, "cursor");
        }
    } else {
        // Ensure the current Fable 1M wire id is always present for gateway discovery.
        push(&mut data, &mut seen, anthropic_list_model_id("claude-fable-5-1"), "cursor");
    }

    Json(json!({
        "object": "list",
        "data": data,
    }))
}
