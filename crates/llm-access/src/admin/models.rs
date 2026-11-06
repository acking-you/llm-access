//! Codex/Kiro model-catalog and cross-provider token-price administration.

use super::*;
use crate::model_catalog_sync::{self, ModelCatalogSyncError};

#[derive(Debug, Deserialize)]
pub(crate) struct UpsertModelTokenPriceRequest {
    pub(crate) provider_type: String,
    pub(crate) model: String,
    pub(crate) input_price_per_million_usd: f64,
    pub(crate) cached_input_price_per_million_usd: f64,
    pub(crate) cache_write_input_price_per_million_usd: f64,
    pub(crate) output_price_per_million_usd: f64,
}

/// Optional account whose credentials fetch the upstream model catalog.
#[derive(Debug, Deserialize)]
pub(crate) struct ModelCatalogSyncQuery {
    account_name: Option<String>,
}

impl ModelCatalogSyncQuery {
    fn account_name(&self) -> Option<&str> {
        self.account_name
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
    }
}

pub(crate) async fn get_admin_codex_model_catalog(
    State(state): State<HttpState>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match model_catalog_sync::codex_model_catalog_view(state.admin_model_catalog_store.as_ref())
        .await
    {
        Ok(view) => Json(view).into_response(),
        Err(err) => {
            tracing::error!(error = %format!("{err:#}"), "failed to load the Codex model catalog");
            internal_error("Failed to load the Codex model catalog").into_response()
        },
    }
}

pub(crate) async fn sync_admin_codex_model_catalog(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Query(query): Query<ModelCatalogSyncQuery>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let outcome =
        match model_catalog_sync::sync_codex_model_catalog(&state, query.account_name()).await {
            Ok(outcome) => outcome,
            Err(err) => return model_catalog_sync_error(err).into_response(),
        };
    match model_catalog_sync::codex_model_catalog_view(state.admin_model_catalog_store.as_ref())
        .await
    {
        Ok(catalog) => {
            Json(serde_json::json!({ "result": outcome, "catalog": catalog })).into_response()
        },
        Err(_) => internal_error("Failed to load the Codex model catalog").into_response(),
    }
}

pub(crate) async fn get_admin_kiro_model_catalog(
    State(state): State<HttpState>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match model_catalog_sync::kiro_model_catalog_view(state.admin_model_catalog_store.as_ref())
        .await
    {
        Ok(view) => Json(view).into_response(),
        Err(err) => {
            tracing::error!(error = %format!("{err:#}"), "failed to load the Kiro model catalog");
            internal_error("Failed to load the Kiro model catalog").into_response()
        },
    }
}

pub(crate) async fn sync_admin_kiro_model_catalog(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Query(query): Query<ModelCatalogSyncQuery>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let outcome =
        match model_catalog_sync::sync_kiro_model_catalog(&state, query.account_name()).await {
            Ok(outcome) => outcome,
            Err(err) => return model_catalog_sync_error(err).into_response(),
        };
    match model_catalog_sync::kiro_model_catalog_view(state.admin_model_catalog_store.as_ref())
        .await
    {
        Ok(catalog) => {
            Json(serde_json::json!({ "result": outcome, "catalog": catalog })).into_response()
        },
        Err(_) => internal_error("Failed to load the Kiro model catalog").into_response(),
    }
}

fn model_catalog_sync_error(error: ModelCatalogSyncError) -> AdminHttpError {
    match error {
        ModelCatalogSyncError::AccountNotFound(name) => AdminHttpError {
            status: StatusCode::NOT_FOUND,
            message: format!("Account `{name}` was not found"),
        },
        ModelCatalogSyncError::NoAccount(message) => AdminHttpError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: message.to_string(),
        },
        ModelCatalogSyncError::Upstream(err) => {
            tracing::warn!(error = %format!("{err:#}"), "upstream model catalog sync failed");
            AdminHttpError {
                status: StatusCode::BAD_GATEWAY,
                message: format!("{err:#}"),
            }
        },
        ModelCatalogSyncError::Internal(err) => {
            tracing::error!(error = %format!("{err:#}"), "model catalog sync failed");
            AdminHttpError {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                message: err.to_string(),
            }
        },
    }
}

pub(crate) async fn list_admin_kiro_models(
    State(state): State<HttpState>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    Json(AdminKiroModelsResponse {
        models: state
            .kiro_model_registry
            .list()
            .into_iter()
            .map(admin_kiro_model_summary)
            .collect(),
    })
    .into_response()
}

pub(crate) async fn get_admin_kiro_model(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(model_id): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let Some(model) = state.kiro_model_registry.resolve(&model_id) else {
        return not_found("Kiro model not found").into_response();
    };
    Json(AdminKiroModelDetail {
        summary: admin_kiro_model_summary(model.clone()),
        system_prompt: model.system_prompt,
    })
    .into_response()
}

pub(crate) async fn create_admin_kiro_model(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Json(request): Json<CreateAdminKiroModelRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let model_id = match normalize_admin_kiro_model_id(&request.model_id) {
        Ok(value) => value,
        Err(err) => return err.into_response(),
    };
    if state.kiro_model_registry.resolve(&model_id).is_some() {
        return conflict("Kiro model already exists").into_response();
    }
    let display_name = match normalize_admin_kiro_display_name(&request.display_name) {
        Ok(value) => value,
        Err(err) => return err.into_response(),
    };
    let target_model_id = match normalize_admin_kiro_target_model(&state, &request.target_model_id)
    {
        Ok(value) => value,
        Err(err) => return err.into_response(),
    };
    let system_prompt = match normalize_admin_kiro_system_prompt(request.system_prompt) {
        Ok(value) => value,
        Err(err) => return err.into_response(),
    };
    let system_prompt_token_offset =
        match normalize_admin_kiro_system_prompt_token_offset(request.system_prompt_token_offset) {
            Ok(value) => value,
            Err(err) => return err.into_response(),
        };
    let now = now_ms();
    let profile = match state
        .admin_kiro_model_store
        .upsert_admin_kiro_model_profile(UpsertAdminKiroModelProfile {
            model_id: model_id.clone(),
            kind: KIRO_MODEL_PROFILE_KIND_CUSTOM.to_string(),
            display_name,
            target_model_id,
            system_prompt,
            enabled: request.enabled,
            subtract_system_prompt_tokens: request.subtract_system_prompt_tokens,
            system_prompt_token_offset,
            created_at_ms: now,
            updated_at_ms: now,
        })
        .await
    {
        Ok(profile) => profile,
        Err(err) => {
            tracing::error!(error = %err, "failed to create Kiro model profile");
            return internal_error("Failed to create Kiro model").into_response();
        },
    };
    if let Err(err) = state.kiro_model_registry.upsert(profile) {
        tracing::error!(error = %err, "failed to refresh Kiro model registry after create");
        return internal_error("Failed to refresh Kiro model registry").into_response();
    }
    get_admin_kiro_model(State(state), headers, Path(model_id)).await
}

pub(crate) async fn patch_admin_kiro_model(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(model_id): Path<String>,
    Json(request): Json<PatchAdminKiroModelRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let Some(current) = state.kiro_model_registry.resolve(&model_id) else {
        return not_found("Kiro model not found").into_response();
    };
    let display_name = match request.display_name {
        Some(value) => match normalize_admin_kiro_display_name(&value) {
            Ok(value) => value,
            Err(err) => return err.into_response(),
        },
        None => current.display_name.clone(),
    };
    let target_model_id = match request.target_model_id {
        Some(value) => match normalize_admin_kiro_target_model(&state, &value) {
            Ok(value) => value,
            Err(err) => return err.into_response(),
        },
        None => current.target_model_id.clone(),
    };
    let system_prompt = match next_admin_kiro_system_prompt(
        current.system_prompt.clone(),
        request.system_prompt,
        request.clear_system_prompt,
    ) {
        Ok(value) => value,
        Err(err) => return err.into_response(),
    };
    let enabled = request.enabled.unwrap_or(current.enabled);
    let subtract_system_prompt_tokens = request
        .subtract_system_prompt_tokens
        .unwrap_or(current.subtract_system_prompt_tokens);
    let system_prompt_token_offset = match request.system_prompt_token_offset {
        Some(value) => match normalize_admin_kiro_system_prompt_token_offset(value) {
            Ok(value) => value,
            Err(err) => return err.into_response(),
        },
        None => current.system_prompt_token_offset,
    };
    if current.builtin && !enabled {
        return bad_request("Built-in Kiro models cannot be disabled").into_response();
    }
    let profile = match state
        .admin_kiro_model_store
        .upsert_admin_kiro_model_profile(UpsertAdminKiroModelProfile {
            model_id: current.model_id.clone(),
            kind: if current.builtin {
                KIRO_MODEL_PROFILE_KIND_BUILTIN_OVERRIDE.to_string()
            } else {
                KIRO_MODEL_PROFILE_KIND_CUSTOM.to_string()
            },
            display_name,
            target_model_id,
            system_prompt,
            enabled,
            subtract_system_prompt_tokens,
            system_prompt_token_offset,
            created_at_ms: current.created_at_ms,
            updated_at_ms: now_ms(),
        })
        .await
    {
        Ok(profile) => profile,
        Err(err) => {
            tracing::error!(error = %err, model_id, "failed to update Kiro model profile");
            return internal_error("Failed to update Kiro model").into_response();
        },
    };
    if let Err(err) = state.kiro_model_registry.upsert(profile) {
        tracing::error!(error = %err, model_id, "failed to refresh Kiro model registry after update");
        return internal_error("Failed to refresh Kiro model registry").into_response();
    }
    get_admin_kiro_model(State(state), headers, Path(model_id)).await
}

pub(crate) async fn delete_admin_kiro_model(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(model_id): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let Some(current) = state.kiro_model_registry.resolve(&model_id) else {
        return not_found("Kiro model not found").into_response();
    };
    if current.builtin {
        return conflict("Built-in Kiro models cannot be deleted").into_response();
    }
    match state
        .admin_kiro_model_store
        .delete_admin_kiro_model_profile(&current.model_id)
        .await
    {
        Ok(Some(_)) => {},
        Ok(None) => return not_found("Kiro model not found").into_response(),
        Err(err) => {
            tracing::error!(error = %err, model_id, "failed to delete Kiro model profile");
            return internal_error("Failed to delete Kiro model").into_response();
        },
    }
    if let Err(err) = state.kiro_model_registry.remove(&current.model_id) {
        tracing::error!(error = %err, model_id, "failed to refresh Kiro model registry after delete");
        return internal_error("Failed to refresh Kiro model registry").into_response();
    }
    StatusCode::NO_CONTENT.into_response()
}

fn admin_kiro_model_summary(model: crate::kiro_models::ManagedKiroModel) -> AdminKiroModelSummary {
    let system_prompt_bytes = model.system_prompt_bytes();
    let system_prompt_sha256 = model.system_prompt_sha256();
    AdminKiroModelSummary {
        model_id: model.model_id,
        display_name: model.display_name,
        target_model_id: model.target_model_id,
        enabled: model.enabled,
        builtin: model.builtin,
        upstream: model.upstream,
        overridden: model.overridden,
        system_prompt_bytes,
        system_prompt_sha256,
        subtract_system_prompt_tokens: model.subtract_system_prompt_tokens,
        system_prompt_token_offset: model.system_prompt_token_offset,
        created_at_ms: model.created_at_ms,
        updated_at_ms: model.updated_at_ms,
    }
}

fn normalize_admin_kiro_model_id(value: &str) -> Result<String, AdminHttpError> {
    let value = value.trim();
    if value.is_empty() {
        return Err(bad_request("Kiro model id is required"));
    }
    if value.len() > MAX_ADMIN_KIRO_MODEL_ID_BYTES {
        return Err(bad_request("Kiro model id is too long"));
    }
    if value
        .chars()
        .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err(bad_request("Kiro model id cannot contain whitespace or control characters"));
    }
    Ok(value.to_string())
}

fn normalize_admin_kiro_display_name(value: &str) -> Result<String, AdminHttpError> {
    let value = value.trim();
    if value.is_empty() {
        return Err(bad_request("Kiro model display name is required"));
    }
    if value.len() > MAX_ADMIN_KIRO_MODEL_DISPLAY_NAME_BYTES {
        return Err(bad_request("Kiro model display name is too long"));
    }
    Ok(value.to_string())
}

fn normalize_admin_kiro_target_model(
    state: &HttpState,
    value: &str,
) -> Result<String, AdminHttpError> {
    let target = normalize_admin_kiro_model_id(value)?;
    let Some(model) = state.kiro_model_registry.resolve(&target) else {
        return Err(bad_request("Kiro target model does not exist"));
    };
    if !model.builtin {
        return Err(bad_request("Kiro target model must be a built-in model"));
    }
    Ok(target)
}

fn normalize_admin_kiro_system_prompt(
    value: Option<String>,
) -> Result<Option<String>, AdminHttpError> {
    let value = value.filter(|prompt| !prompt.is_empty());
    if value
        .as_ref()
        .is_some_and(|prompt| prompt.len() > MAX_ADMIN_KIRO_MODEL_SYSTEM_PROMPT_BYTES)
    {
        return Err(bad_request("Kiro model system prompt exceeds 1 MiB"));
    }
    Ok(value)
}

pub(crate) fn next_admin_kiro_system_prompt(
    current: Option<String>,
    requested: Option<String>,
    clear: bool,
) -> Result<Option<String>, AdminHttpError> {
    if clear {
        return Ok(None);
    }
    if requested.as_ref().is_some_and(|prompt| !prompt.is_empty()) {
        return normalize_admin_kiro_system_prompt(requested);
    }
    Ok(current)
}

pub(crate) fn default_true() -> bool {
    true
}

pub(crate) fn default_kiro_system_prompt_token_offset() -> u64 {
    DEFAULT_KIRO_SYSTEM_PROMPT_TOKEN_OFFSET
}

fn normalize_admin_kiro_system_prompt_token_offset(value: u64) -> Result<u64, AdminHttpError> {
    if value > 1_000_000 {
        return Err(bad_request("Kiro system prompt token offset is too large"));
    }
    Ok(value)
}


pub(crate) fn normalize_model_price_provider(value: &str) -> Result<ProviderType, AdminHttpError> {
    ProviderType::from_storage_str(value.trim()).ok_or_else(|| {
        bad_request("provider_type must be `codex`, `kiro`, `cursor`, `antigravity`, or `opencode`")
    })
}

pub(crate) fn normalize_model_price_model(value: &str) -> Result<String, AdminHttpError> {
    let value = value.trim();
    if value.is_empty() {
        return Err(bad_request("model is required"));
    }
    if value.len() > MAX_MODEL_PRICE_ID_LEN {
        return Err(bad_request("model exceeds 255 bytes"));
    }
    if value
        .chars()
        .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err(bad_request("model cannot contain whitespace or control characters"));
    }
    Ok(value.to_string())
}

pub(crate) fn normalize_model_price_rate(value: f64, field: &str) -> Result<f64, AdminHttpError> {
    if !value.is_finite() || !(0.0..=MAX_MODEL_PRICE_PER_MILLION_USD).contains(&value) {
        return Err(bad_request(&format!(
            "{field} must be a finite number between 0 and {MAX_MODEL_PRICE_PER_MILLION_USD}"
        )));
    }
    Ok(value)
}

pub(crate) async fn list_admin_model_token_prices(
    State(state): State<HttpState>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match state
        .admin_account_usage_store
        .list_admin_model_token_prices()
        .await
    {
        Ok(prices) => Json(serde_json::json!({ "prices": prices })).into_response(),
        Err(_) => internal_error("Failed to list model token prices").into_response(),
    }
}

pub(crate) async fn upsert_admin_model_token_price(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Json(request): Json<UpsertModelTokenPriceRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let price = match normalize_upsert_model_token_price(request) {
        Ok(price) => price,
        Err(response) => return response.into_response(),
    };
    match state
        .admin_account_usage_store
        .upsert_admin_model_token_price(price)
        .await
    {
        Ok(price) => Json(price).into_response(),
        Err(_) => internal_error("Failed to update model token price").into_response(),
    }
}

pub(crate) fn normalize_upsert_model_token_price(
    request: UpsertModelTokenPriceRequest,
) -> Result<UpsertAdminModelTokenPrice, AdminHttpError> {
    Ok(UpsertAdminModelTokenPrice {
        provider_type: normalize_model_price_provider(&request.provider_type)?,
        model: normalize_model_price_model(&request.model)?,
        input_price_per_million_usd: normalize_model_price_rate(
            request.input_price_per_million_usd,
            "input_price_per_million_usd",
        )?,
        cached_input_price_per_million_usd: normalize_model_price_rate(
            request.cached_input_price_per_million_usd,
            "cached_input_price_per_million_usd",
        )?,
        output_price_per_million_usd: normalize_model_price_rate(
            request.output_price_per_million_usd,
            "output_price_per_million_usd",
        )?,
        cache_write_input_price_per_million_usd: normalize_model_price_rate(
            request.cache_write_input_price_per_million_usd,
            "cache_write_input_price_per_million_usd",
        )?,
        updated_at_ms: now_ms(),
    })
}

pub(crate) async fn delete_admin_model_token_price(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path((provider_type, model)): Path<(String, String)>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let provider_type = match normalize_model_price_provider(&provider_type) {
        Ok(provider_type) => provider_type,
        Err(response) => return response.into_response(),
    };
    let model = match normalize_model_price_model(&model) {
        Ok(model) => model,
        Err(response) => return response.into_response(),
    };
    match state
        .admin_account_usage_store
        .delete_admin_model_token_price(provider_type, &model)
        .await
    {
        Ok(true) => Json(serde_json::json!({ "status": "ok" })).into_response(),
        Ok(false) => not_found("Model token price not found").into_response(),
        Err(_) => internal_error("Failed to delete model token price").into_response(),
    }
}
