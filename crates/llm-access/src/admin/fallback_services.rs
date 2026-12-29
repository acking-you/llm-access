//! Custom services for Kiro routing policies.
use serde_json::json;

use super::*;

fn inventory(config: &core_store::AdminRuntimeConfig) -> Response {
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "services":config.fallback_services,
            "liftgate":crate::provider::liftgate::policy(),
            "families":core_store::ModelFamily::ALL,
            "model_mappings":config.fallback_model_mappings,
        })),
    )
        .into_response()
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MappingUpdate {
    previous: Vec<core_store::FamilyMapping>,
    mappings: Vec<core_store::FamilyMapping>,
}

pub(crate) async fn save_family_mappings(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Json(update): Json<MappingUpdate>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let _guard = config::RUNTIME_CONFIG_UPDATE_LOCK.lock().await;
    let mut config = match state.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => config,
        Err(_) => return internal_error("Failed to load model mappings").into_response(),
    };
    if config.fallback_model_mappings != update.previous {
        return conflict("Model mappings changed. Reload before saving.").into_response();
    }
    if let Err(message) =
        core_store::FamilyMapping::validate(&update.mappings, &config.fallback_services)
    {
        return bad_request(message).into_response();
    }
    if update.mappings.iter().any(|rule| {
        rule.destination == core_store::LIFTGATE_DESTINATION
            && !update.previous.contains(rule)
            && !crate::provider::liftgate::target_supported(&rule.target)
    }) {
        return bad_request(
            "The selected model is unavailable in the Liftgate Claude Code catalog.",
        )
        .into_response();
    }
    if config.fallback_model_mappings == update.mappings {
        return inventory(&config);
    }
    config.fallback_model_mappings = update.mappings;
    match state
        .admin_config_store
        .update_admin_runtime_config(config)
        .await
    {
        Ok(saved) => inventory(&saved),
        Err(_) => internal_error("Failed to save model mappings").into_response(),
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RecoveryQuery {
    usage_id: String,
}

pub(crate) async fn liftgate_recovery_detail(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<RecoveryQuery>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let result = crate::provider::liftgate::detail(
        &id,
        &query.usage_id,
        state.provider_state.liftgate_limiter(),
    )
    .await;
    let (status, body) = match result {
        Ok(body) => (StatusCode::OK, body),
        Err(status) => (
            status,
            json!({"error":match status {
                StatusCode::NOT_FOUND=>"Recovery record expired or not found",
                StatusCode::TOO_MANY_REQUESTS=>"Liftgate request window full",
                StatusCode::BAD_REQUEST=>"Invalid recovery reference",
                _=>"Liftgate details unavailable",
            }}),
        ),
    };
    (status, [(header::CACHE_CONTROL, "no-store")], Json(body)).into_response()
}

pub(crate) async fn list_fallback_services(
    State(state): State<HttpState>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match state.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => inventory(&config),
        Err(_) => internal_error("Failed to load fallback services").into_response(),
    }
}

pub(crate) async fn save_fallback_service(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Json(service): Json<core_store::FallbackService>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    if crate::provider::liftgate::reserved_url(&service.base_url) {
        return bad_request("Reserved Liftgate service endpoint").into_response();
    }
    let _guard = config::RUNTIME_CONFIG_UPDATE_LOCK.lock().await;
    let mut config = match state.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => config,
        Err(_) => return internal_error("Failed to load fallback services").into_response(),
    };
    let mut services = config.fallback_services.clone();
    if let Some(existing) = services
        .iter_mut()
        .find(|existing| existing.id == service.id.trim())
    {
        *existing = service;
    } else {
        services.push(service);
    }
    config.fallback_services =
        match core_store::normalize_fallback_services(services, &config.fallback_services) {
            Ok(services) => services,
            Err(message) => return bad_request(message).into_response(),
        };
    match state
        .admin_config_store
        .update_admin_runtime_config(config)
        .await
    {
        Ok(config) => inventory(&config),
        Err(_) => internal_error("Failed to save fallback service").into_response(),
    }
}

pub(crate) async fn probe_fallback_models(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let config = match state.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => config,
        Err(_) => return internal_error("Failed to load fallback services").into_response(),
    };
    let Some(service) = config
        .fallback_services
        .iter()
        .find(|service| service.id == id)
    else {
        return not_found("Fallback service not found").into_response();
    };
    let models = match discover_models(&service.base_url, &service.api_key, service.protocol).await
    {
        Ok(models) => models,
        Err(response) => return response,
    };
    let mut ids: Vec<_> = models
        .iter()
        .filter_map(|model| model.get("id").and_then(serde_json::Value::as_str))
        .filter(|id| !id.is_empty() && id.len() <= 200)
        .collect();
    ids.sort_unstable();
    ids.dedup();
    Json(json!({"models":ids})).into_response()
}

pub(super) async fn validate_graph_services(
    state: &HttpState,
    policy: &core_store::FallbackConfig,
) -> Result<(), AdminHttpError> {
    if let Some(key_id) = policy.review_opencode_key_id.as_deref() {
        let key = state
            .admin_key_store
            .get_admin_key(key_id)
            .await
            .map_err(|_| internal_error("Failed to validate OpenCode review key"))?
            .ok_or_else(|| bad_request("OpenCode review key does not exist"))?;
        if !key.is_opencode_reviewer() {
            return Err(bad_request(
                "OpenCode review key must be active and private, with moderation and request \
                 logging disabled",
            ));
        }
    }
    let Some(graph) = &policy.graph else {
        return Ok(());
    };
    let config = state
        .admin_config_store
        .get_admin_runtime_config()
        .await
        .map_err(|_| internal_error("Failed to validate graph services"))?;
    if graph
        .stages
        .iter()
        .flat_map(|stage| &stage.nodes)
        .any(|node| {
            node.provider_type == "custom"
                && !config
                    .fallback_services
                    .iter()
                    .any(|service| Some(&service.id) == node.service_id.as_ref())
        })
    {
        return Err(bad_request("Every custom node must reference a saved fallback service"));
    }
    Ok(())
}

/// Fetch only the model catalog from the configured managed connection. No
/// inventory loading and no credentials cross the administrator response.
pub(crate) async fn probe_managed_fallback_models(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(provider): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    if provider != "cursor" {
        return bad_request("Managed provider must be cursor").into_response();
    }
    let config = match state.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => config,
        Err(_) => return internal_error("Failed to load managed connection").into_response(),
    };
    let (base, key) = crate::fallback_service::managed_endpoint(&config, &provider, "");
    if base.is_empty() || key.is_empty() {
        return bad_request(
            "Managed fallback connection is not configured; models can be entered manually",
        )
        .into_response();
    }
    let models =
        match discover_models(base, key, core_store::FallbackServiceProtocol::Responses).await {
            Ok(models) => models,
            Err(response) => return response,
        };
    let mut models: Vec<_> = models
        .iter()
        .filter_map(|row| {
            let model = row.get("id")?.as_str()?;
            let owner=row.get("owned_by")?.as_str()?;
            (!model.is_empty()
                && model.len() <= 200
                && matches!(owner, "cursor" | "grok"))
            .then_some((owner, model))
        })
        .collect();
    models.sort_unstable();
    models.dedup();
    Json(json!({"models": models.into_iter().map(|(provider, model)| json!({"provider":provider,"model":model})).collect::<Vec<_>>()})).into_response()
}

async fn discover_models(
    base: &str,
    key: &str,
    protocol: core_store::FallbackServiceProtocol,
) -> Result<Vec<serde_json::Value>, Response> {
    let url = crate::fallback_service::endpoint_url(base, "models")
        .map_err(|message| bad_request(&message).into_response())?;
    let request = crate::fallback_service::authenticate(
        crate::fallback_service::CLIENT
            .get(url)
            .timeout(Duration::from_secs(15)),
        protocol,
        key,
    );
    let mut response = match request.send().await {
        Ok(response) if response.status().is_success() => response,
        Ok(response) => return Err((StatusCode::BAD_GATEWAY, Json(json!({"error":format!("Model discovery returned HTTP {}. Models can also be entered manually.",response.status().as_u16())}))).into_response()),
        Err(_) => return Err((StatusCode::BAD_GATEWAY, Json(json!({"error":"Model discovery failed or timed out. Models can also be entered manually."}))).into_response()),
    };
    let mut bytes = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) if bytes.len() + chunk.len() <= 1024 * 1024 => {
                bytes.extend_from_slice(&chunk)
            },
            Ok(None) => break,
            _ => {
                return Err(bad_request(
                    "Model discovery response exceeds the limit or is incomplete",
                )
                .into_response())
            },
        }
    }
    let mut value: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|_| bad_request("Model discovery did not return JSON").into_response())?;
    value
        .get_mut("data")
        .and_then(serde_json::Value::as_array_mut)
        .map(std::mem::take)
        .ok_or_else(|| {
            bad_request(
                "Model discovery requires a data array; enter models manually for this service",
            )
            .into_response()
        })
}
