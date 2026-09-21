//! Reusable custom-service connections for the Codex routing canvas.
use serde_json::json;

use super::*;

pub(crate) async fn list_fallback_services(
    State(state): State<HttpState>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match state.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => (
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({"services":config.fallback_services})),
        )
            .into_response(),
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
        Ok(config) => (
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({"services":config.fallback_services})),
        )
            .into_response(),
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
    let mut url = match url::Url::parse(&service.base_url) {
        Ok(url) => url,
        Err(_) => return bad_request("Invalid service URL").into_response(),
    };
    let path = url.path().trim_end_matches('/');
    let path = if path.is_empty() { "/v1" } else { path };
    url.set_path(&format!("{path}/models"));
    let client = match reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(15))
        .build()
    {
        Ok(client) => client,
        Err(_) => return internal_error("Failed to create probe client").into_response(),
    };
    let request = client.get(url);
    let request = if service.protocol == core_store::FallbackServiceProtocol::AnthropicMessages {
        request
            .header("x-api-key", &service.api_key)
            .header("anthropic-version", "2023-06-01")
    } else {
        request.bearer_auth(&service.api_key)
    };
    let mut response = match request.send().await {
        Ok(response) if response.status().is_success() => response,
        Ok(response) => return (StatusCode::BAD_GATEWAY, Json(json!({"error":format!("Model discovery returned HTTP {}. Models can also be entered manually.",response.status().as_u16())}))).into_response(),
        Err(_) => return (StatusCode::BAD_GATEWAY, Json(json!({"error":"Model discovery failed or timed out. Models can also be entered manually."}))).into_response(),
    };
    let mut bytes = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) if bytes.len() + chunk.len() <= 1024 * 1024 => {
                bytes.extend_from_slice(&chunk)
            },
            Ok(None) => break,
            _ => {
                return bad_request("Model discovery response exceeds the limit or is incomplete")
                    .into_response()
            },
        }
    }
    let value: serde_json::Value = match serde_json::from_slice(&bytes) {
        Ok(value) => value,
        Err(_) => return bad_request("Model discovery did not return JSON").into_response(),
    };
    let Some(models) = value.get("data").and_then(serde_json::Value::as_array) else {
        return bad_request(
            "Model discovery requires a data array; enter models manually for this service",
        )
        .into_response();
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
    policy: &core_store::CodexFallbackConfig,
) -> Result<(), AdminHttpError> {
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
