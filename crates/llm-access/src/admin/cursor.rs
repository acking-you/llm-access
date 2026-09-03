//! Cursor-specific local administration routes.
//!
//! The handlers reuse the shared admin policy and store traits from the parent
//! module, but the router is mounted only by the standalone Cursor binary.

use llm_access_core::store::{AdminCursorAccountPatch, NewAdminCursorAccount};

use super::*;

#[derive(Debug, Default, Deserialize)]
pub(crate) struct AdminCursorAccountListQuery {
    #[serde(default)]
    q: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    offset: Option<usize>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CreateAdminCursorAccountRequest {
    name: String,
    #[serde(default)]
    upstream_provider: Option<String>,
    #[serde(default)]
    label: Option<String>,
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    user_id: Option<String>,
    auth_json: serde_json::Value,
    #[serde(default)]
    request_max_concurrency: Option<u64>,
    #[serde(default)]
    request_min_start_interval_ms: Option<u64>,
    #[serde(default)]
    request_rpm_limit: Option<u64>,
    #[serde(default)]
    proxy_mode: Option<String>,
    #[serde(default)]
    proxy_config_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct PatchAdminCursorAccountRequest {
    #[serde(default, deserialize_with = "deserialize_present_optional_string")]
    label: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_present_optional_string")]
    email: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_present_optional_string")]
    user_id: Option<Option<String>>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    auth_json: Option<serde_json::Value>,
    #[serde(default)]
    request_max_concurrency: Option<u64>,
    #[serde(default)]
    request_min_start_interval_ms: Option<u64>,
    #[serde(default)]
    request_rpm_limit: Option<u64>,
    #[serde(default)]
    request_max_concurrency_unlimited: bool,
    #[serde(default)]
    request_min_start_interval_ms_unlimited: bool,
    #[serde(default)]
    proxy_mode: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present_optional_string")]
    proxy_config_id: Option<Option<String>>,
}

fn deserialize_present_optional_string<'de, D>(
    deserializer: D,
) -> Result<Option<Option<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer).map(Some)
}

pub(super) fn router(state: CursorAdminState) -> axum::Router {
    axum::Router::new()
        .route("/admin/cursor-gateway/keys", axum::routing::get(list_keys).post(create_key))
        .route(
            "/admin/cursor-gateway/keys/{key_id}",
            axum::routing::patch(patch_key).delete(delete_key),
        )
        .route(
            "/admin/cursor-gateway/account-groups",
            axum::routing::get(list_account_groups).post(create_account_group),
        )
        .route(
            "/admin/cursor-gateway/account-group-options",
            axum::routing::get(list_account_group_options),
        )
        .route(
            "/admin/cursor-gateway/account-groups/{group_id}",
            axum::routing::patch(patch_account_group).delete(delete_account_group),
        )
        .route(
            "/admin/cursor-gateway/accounts",
            axum::routing::get(list_accounts).post(create_account),
        )
        .route(
            "/admin/cursor-gateway/accounts/{name}",
            axum::routing::patch(patch_account).delete(delete_account),
        )
        .route(
            "/admin/cursor-gateway/accounts/{name}/usage-rollup",
            axum::routing::get(get_account_usage),
        )
        .route(
            "/admin/cursor-gateway/accounts/{name}/refresh-upstream",
            axum::routing::post(refresh_account_upstream),
        )
        .with_state(state)
}

async fn list_keys(
    State(state): State<CursorAdminState>,
    headers: HeaderMap,
    Query(query): Query<AdminKeyListQuery>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let page_request = admin_page_request(AdminListQuery {
        limit: query.limit,
        offset: query.offset,
    });
    let filter = admin_key_page_query(&query);
    let page = match state
        .admin_key_store
        .list_admin_keys_filtered_page(Some(PROVIDER_CURSOR), &filter, page_request)
        .await
    {
        Ok(page) => page,
        Err(_) => return internal_error("Failed to list Cursor gateway keys").into_response(),
    };
    let config = match state.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => config,
        Err(_) => return internal_error("Failed to load llm gateway config").into_response(),
    };
    Json(AdminKeysResponse {
        keys: page.keys,
        summary: page.summary,
        auth_cache_ttl_seconds: config.auth_cache_ttl_seconds,
        total: page.total,
        limit: page.limit,
        offset: page.offset,
        has_more: page.has_more,
        generated_at: now_ms(),
    })
    .into_response()
}

async fn create_key(
    State(state): State<CursorAdminState>,
    headers: HeaderMap,
    Json(request): Json<CreateLlmGatewayKeyRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let name = match normalize_name(&request.name) {
        Ok(name) => name,
        Err(response) => return response.into_response(),
    };
    if let Err(response) =
        validate_i64_backed_u64("quota_billable_limit", request.quota_billable_limit)
    {
        return response.into_response();
    }
    if let Err(response) = validate_codex_request_limit_inputs(
        request.request_max_concurrency,
        request.request_min_start_interval_ms,
    ) {
        return response.into_response();
    }
    let secret = generate_secret();
    let key = NewAdminKey {
        id: generate_id("cursor-key"),
        name,
        key_hash: sha256_hex(secret.as_bytes()),
        secret,
        provider_type: PROVIDER_CURSOR.to_string(),
        protocol_family: PROTOCOL_ANTHROPIC.to_string(),
        public_visible: false,
        quota_billable_limit: request.quota_billable_limit,
        request_max_concurrency: request.request_max_concurrency,
        request_min_start_interval_ms: request.request_min_start_interval_ms,
        created_at_ms: now_ms(),
    };
    match state.admin_key_store.create_admin_key(key).await {
        Ok(key) => Json(key).into_response(),
        Err(_) => internal_error("Failed to create Cursor gateway key").into_response(),
    }
}

async fn patch_key(
    State(state): State<CursorAdminState>,
    headers: HeaderMap,
    Path(key_id): Path<String>,
    Json(request): Json<PatchLlmGatewayKeyRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    if !admin_key_matches_provider(state.admin_key_store.as_ref(), &key_id, PROVIDER_CURSOR).await {
        return not_found("Cursor gateway key not found").into_response();
    }
    let patch = match normalize_key_patch_for_cursor(request) {
        Ok(patch) => patch,
        Err(response) => return response.into_response(),
    };
    match state.admin_key_store.patch_admin_key(&key_id, patch).await {
        Ok(Some(key)) if key.provider_type == PROVIDER_CURSOR => Json(key).into_response(),
        Ok(_) => not_found("Cursor gateway key not found").into_response(),
        Err(_) => internal_error("Failed to update Cursor gateway key").into_response(),
    }
}

async fn delete_key(
    State(state): State<CursorAdminState>,
    headers: HeaderMap,
    Path(key_id): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    if !admin_key_matches_provider(state.admin_key_store.as_ref(), &key_id, PROVIDER_CURSOR).await {
        return not_found("Cursor gateway key not found").into_response();
    }
    match state.admin_key_store.delete_admin_key(&key_id).await {
        Ok(Some(key)) => Json(DeleteResponse {
            deleted: true,
            id: key.id,
        })
        .into_response(),
        Ok(None) => not_found("Cursor gateway key not found").into_response(),
        Err(_) => internal_error("Failed to delete Cursor gateway key").into_response(),
    }
}

async fn list_account_groups(
    State(state): State<CursorAdminState>,
    headers: HeaderMap,
    Query(query): Query<AdminListQuery>,
) -> Response {
    list_account_groups_for_provider(
        state.admin_account_group_store.as_ref(),
        headers,
        query,
        PROVIDER_CURSOR,
        "Cursor gateway",
    )
    .await
}

async fn list_account_group_options(
    State(state): State<CursorAdminState>,
    headers: HeaderMap,
) -> Response {
    list_account_group_options_for_provider(
        state.admin_account_group_store.as_ref(),
        headers,
        PROVIDER_CURSOR,
        "Cursor gateway",
    )
    .await
}

async fn create_account_group(
    State(state): State<CursorAdminState>,
    headers: HeaderMap,
    Json(request): Json<CreateLlmGatewayAccountGroupRequest>,
) -> Response {
    create_account_group_for_provider(
        state.admin_account_group_store.as_ref(),
        headers,
        request,
        PROVIDER_CURSOR,
        "cursor-group",
    )
    .await
}

async fn patch_account_group(
    State(state): State<CursorAdminState>,
    headers: HeaderMap,
    Path(group_id): Path<String>,
    Json(request): Json<PatchLlmGatewayAccountGroupRequest>,
) -> Response {
    patch_account_group_for_provider(
        state.admin_account_group_store.as_ref(),
        headers,
        group_id,
        request,
        PROVIDER_CURSOR,
    )
    .await
}

async fn delete_account_group(
    State(state): State<CursorAdminState>,
    headers: HeaderMap,
    Path(group_id): Path<String>,
) -> Response {
    delete_account_group_for_provider(
        state.admin_account_group_store.as_ref(),
        state.admin_key_store.as_ref(),
        headers,
        group_id,
        PROVIDER_CURSOR,
    )
    .await
}

async fn list_accounts(
    State(state): State<CursorAdminState>,
    headers: HeaderMap,
    Query(query): Query<AdminCursorAccountListQuery>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let mut accounts = match state
        .admin_cursor_account_store
        .list_admin_cursor_accounts()
        .await
    {
        Ok(accounts) => accounts,
        Err(_) => return internal_error("Failed to list Cursor accounts").into_response(),
    };
    let summary = summarize_accounts(&accounts);
    if let Some(search) = query
        .q
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        let search = search.to_ascii_lowercase();
        accounts.retain(|account| {
            [
                Some(account.name.as_str()),
                Some(account.upstream_provider.as_storage_str()),
                account.label.as_deref(),
                account.email.as_deref(),
                account.user_id.as_deref(),
            ]
            .into_iter()
            .flatten()
            .any(|value| value.to_ascii_lowercase().contains(&search))
        });
    }
    let total = accounts.len();
    let page = admin_page_request(AdminListQuery {
        limit: query.limit,
        offset: query.offset,
    });
    let start = page.offset.min(total);
    let end = start.saturating_add(page.limit).min(total);
    let accounts = accounts[start..end].to_vec();
    Json(AdminCursorAccountsResponse {
        has_more: end < total,
        accounts,
        summary,
        total,
        limit: page.limit,
        offset: page.offset,
        generated_at: now_ms(),
    })
    .into_response()
}

async fn create_account(
    State(state): State<CursorAdminState>,
    headers: HeaderMap,
    Json(request): Json<CreateAdminCursorAccountRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let account = match normalize_new_account(request) {
        Ok(account) => account,
        Err(response) => return response.into_response(),
    };
    match state
        .admin_cursor_account_store
        .create_admin_cursor_account(account)
        .await
    {
        Ok(account) => match refresh_stored_account(&state, &account.name).await {
            Ok(account) => Json(account).into_response(),
            Err(error) => {
                tracing::warn!(%error, account_name = %account.name, "initial Cursor account upstream refresh failed");
                match state
                    .admin_cursor_account_store
                    .get_admin_cursor_account(&account.name)
                    .await
                {
                    Ok(Some(account)) => Json(account).into_response(),
                    _ => Json(account).into_response(),
                }
            },
        },
        Err(error) => {
            tracing::warn!(%error, "failed to create Cursor account");
            internal_error("Failed to create Cursor account").into_response()
        },
    }
}

async fn patch_account(
    State(state): State<CursorAdminState>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Json(request): Json<PatchAdminCursorAccountRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let refresh_upstream = request.auth_json.is_some()
        || request.proxy_mode.is_some()
        || request.proxy_config_id.is_some();
    let upstream_provider = match state
        .admin_cursor_account_store
        .get_admin_cursor_account(&name)
        .await
    {
        Ok(Some(account)) => account.upstream_provider,
        Ok(None) => return not_found("Cursor account not found").into_response(),
        Err(error) => {
            tracing::warn!(%error, account_name = %name, "failed to load Cursor account");
            return internal_error("Failed to load Cursor account").into_response();
        },
    };
    let patch = match normalize_account_patch(request, upstream_provider) {
        Ok(patch) => patch,
        Err(response) => return response.into_response(),
    };
    match state
        .admin_cursor_account_store
        .patch_admin_cursor_account(&name, patch)
        .await
    {
        Ok(Some(account)) if refresh_upstream => {
            match refresh_stored_account(&state, &name).await {
                Ok(account) => Json(account).into_response(),
                Err(error) => {
                    tracing::warn!(%error, account_name = %name, "Cursor account changed but upstream refresh failed");
                    match state
                        .admin_cursor_account_store
                        .get_admin_cursor_account(&name)
                        .await
                    {
                        Ok(Some(account)) => Json(account).into_response(),
                        _ => Json(account).into_response(),
                    }
                },
            }
        },
        Ok(Some(account)) => Json(account).into_response(),
        Ok(None) => not_found("Cursor account not found").into_response(),
        Err(error) => {
            tracing::warn!(%error, account_name = %name, "failed to patch Cursor account");
            internal_error("Failed to update Cursor account").into_response()
        },
    }
}

async fn delete_account(
    State(state): State<CursorAdminState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match state
        .admin_cursor_account_store
        .delete_admin_cursor_account(&name)
        .await
    {
        Ok(Some(account)) => Json(DeleteResponse {
            deleted: true,
            id: account.name,
        })
        .into_response(),
        Ok(None) => not_found("Cursor account not found").into_response(),
        Err(error) => {
            tracing::warn!(%error, account_name = %name, "failed to delete Cursor account");
            internal_error("Failed to delete Cursor account").into_response()
        },
    }
}

async fn get_account_usage(
    State(state): State<CursorAdminState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    get_admin_account_usage(
        state.admin_account_usage_store.as_ref(),
        headers,
        ProviderType::Cursor,
        name,
    )
    .await
}

async fn refresh_account_upstream(
    State(state): State<CursorAdminState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match state
        .admin_cursor_account_store
        .get_admin_cursor_account(&name)
        .await
    {
        Ok(Some(_)) => {},
        Ok(None) => return not_found("Cursor account not found").into_response(),
        Err(error) => {
            tracing::warn!(%error, account_name = %name, "failed to load Cursor account");
            return internal_error("Failed to load Cursor account").into_response();
        },
    }
    match refresh_stored_account(&state, &name).await {
        Ok(account) => Json(account).into_response(),
        Err(error) => {
            tracing::warn!(%error, account_name = %name, "failed to refresh Cursor account upstream snapshot");
            AdminHttpError {
                status: StatusCode::BAD_GATEWAY,
                message: "Failed to refresh Cursor/Grok upstream account data".to_string(),
            }
            .into_response()
        },
    }
}

async fn refresh_stored_account(
    state: &CursorAdminState,
    name: &str,
) -> anyhow::Result<core_store::AdminCursorAccount> {
    let credential = state
        .admin_cursor_account_store
        .get_admin_cursor_account_credential(name)
        .await?
        .ok_or_else(|| anyhow::anyhow!("Cursor account not found"))?;
    let refreshed = match llm_access_cursor_protocol::account_snapshot::fetch_admin_cursor_snapshot(
        &credential,
    )
    .await
    {
        Ok(refreshed) => refreshed,
        Err(error) => {
            let safe_error = summarize_snapshot_error(&error.to_string());
            state
                .admin_cursor_account_store
                .patch_admin_cursor_account(name, AdminCursorAccountPatch {
                    upstream_snapshot_error: Some(Some(safe_error)),
                    updated_at_ms: now_ms(),
                    ..AdminCursorAccountPatch::default()
                })
                .await?;
            return Err(error);
        },
    };
    let updated_at_ms = now_ms();
    state
        .admin_cursor_account_store
        .patch_admin_cursor_account(name, AdminCursorAccountPatch {
            email: Some(refreshed.email),
            user_id: Some(refreshed.user_id),
            upstream_snapshot: Some(Some(refreshed.snapshot)),
            upstream_snapshot_at_ms: Some(Some(updated_at_ms)),
            upstream_snapshot_error: Some(None),
            updated_at_ms,
            ..AdminCursorAccountPatch::default()
        })
        .await?
        .ok_or_else(|| anyhow::anyhow!("Cursor account not found"))
}

fn summarize_snapshot_error(error: &str) -> String {
    let error = error.split_whitespace().collect::<Vec<_>>().join(" ");
    error.chars().take(512).collect()
}

fn normalize_key_patch_for_cursor(
    mut request: PatchLlmGatewayKeyRequest,
) -> Result<AdminKeyPatch, AdminHttpError> {
    // Cursor shares the common key route, quota, limits, and moderation
    // fields. Provider-specific Codex/Kiro switches are intentionally ignored
    // instead of creating a parallel key schema for this adapter.
    request.public_visible = None;
    request.preferred_pool_strategy = None;
    request.kiro_anthropic_upstream_pool_mode = None;
    request.model_name_map = None;
    request.kiro_model_group_preferences = None;
    request.kiro_model_channel_preferences = None;
    request.codex_fast_enabled = None;
    request.codex_responses_lite_enabled = None;
    request.codex_full_request_logging_enabled = None;
    request.codex_strict_session_rejection_enabled = None;
    request.codex_image_generation_enabled = None;
    request.codex_image_standalone_generation_enabled = None;
    request.codex_image_direct_generation_enabled = None;
    request.kiro_request_validation_enabled = None;
    request.kiro_cache_estimation_enabled = None;
    request.kiro_zero_cache_debug_enabled = None;
    request.kiro_full_request_logging_enabled = None;
    request.kiro_policy_fallback_enabled = None;
    request.kiro_policy_fallback_model = None;
    request.kiro_remote_media_resolution_enabled = None;
    request.kiro_latency_routing_enabled = None;
    request.kiro_thinking_guard_enabled = None;
    request.kiro_cache_policy_override_json = None;
    request.kiro_billable_model_multipliers_override_json = None;
    normalize_key_patch(request)
}

fn normalize_new_account(
    request: CreateAdminCursorAccountRequest,
) -> Result<NewAdminCursorAccount, AdminHttpError> {
    validate_account_limits(
        request.request_max_concurrency,
        request.request_min_start_interval_ms,
        request.request_rpm_limit,
    )?;
    let proxy_mode = normalize_proxy_mode(request.proxy_mode.as_deref().unwrap_or("inherit"))?;
    let proxy_config_id = normalize_optional_string_option(request.proxy_config_id.as_deref());
    if proxy_mode == "fixed" && proxy_config_id.is_none() {
        return Err(bad_request("fixed proxy_mode requires proxy_config_id"));
    }
    let proxy_config_id = (proxy_mode == "fixed").then_some(proxy_config_id).flatten();
    let upstream_provider =
        normalize_upstream(request.upstream_provider.as_deref().unwrap_or("cursor"))?;
    Ok(NewAdminCursorAccount {
        name: normalize_account_name(&request.name)?,
        upstream_provider,
        label: normalize_optional_string_option(request.label.as_deref()),
        email: normalize_optional_string_option(request.email.as_deref()),
        user_id: normalize_optional_string_option(request.user_id.as_deref()),
        source: "admin".to_string(),
        auth_json: normalize_auth_json(request.auth_json, Some(upstream_provider))?,
        request_max_concurrency: request.request_max_concurrency,
        request_min_start_interval_ms: request.request_min_start_interval_ms,
        request_rpm_limit: request
            .request_rpm_limit
            .unwrap_or(core_store::DEFAULT_CURSOR_REQUEST_RPM_LIMIT),
        proxy_mode,
        proxy_config_id,
        created_at_ms: now_ms(),
    })
}

fn normalize_account_patch(
    request: PatchAdminCursorAccountRequest,
    upstream_provider: core_store::CursorUpstream,
) -> Result<AdminCursorAccountPatch, AdminHttpError> {
    let request_max_concurrency = if request.request_max_concurrency_unlimited {
        Some(None)
    } else {
        request.request_max_concurrency.map(Some)
    };
    let request_min_start_interval_ms = if request.request_min_start_interval_ms_unlimited {
        Some(None)
    } else {
        request.request_min_start_interval_ms.map(Some)
    };
    validate_account_limits(
        request_max_concurrency.flatten(),
        request_min_start_interval_ms.flatten(),
        request.request_rpm_limit,
    )?;
    let proxy_mode = request
        .proxy_mode
        .as_deref()
        .map(normalize_proxy_mode)
        .transpose()?;
    let mut proxy_config_id = request.proxy_config_id.map(|value| {
        value.and_then(|value| normalize_optional_string_option(Some(value.as_str())))
    });
    if matches!(proxy_mode.as_deref(), Some("fixed"))
        && proxy_config_id.as_ref().and_then(Option::as_ref).is_none()
    {
        return Err(bad_request("fixed proxy_mode requires proxy_config_id"));
    }
    if matches!(proxy_mode.as_deref(), Some("inherit" | "none")) {
        proxy_config_id = Some(None);
    }
    Ok(AdminCursorAccountPatch {
        label: normalize_present_optional_string(request.label),
        email: normalize_present_optional_string(request.email),
        user_id: normalize_present_optional_string(request.user_id),
        status: request
            .status
            .as_deref()
            .map(normalize_status)
            .transpose()?,
        auth_json: request
            .auth_json
            .map(|value| normalize_auth_json(value, Some(upstream_provider)))
            .transpose()?,
        request_max_concurrency,
        request_min_start_interval_ms,
        request_rpm_limit: request.request_rpm_limit,
        proxy_mode,
        proxy_config_id,
        last_error: None,
        upstream_snapshot: None,
        upstream_snapshot_at_ms: None,
        upstream_snapshot_error: None,
        updated_at_ms: now_ms(),
    })
}

fn validate_account_limits(
    max_concurrency: Option<u64>,
    min_start_interval_ms: Option<u64>,
    rpm_limit: Option<u64>,
) -> Result<(), AdminHttpError> {
    validate_codex_request_limit_inputs(max_concurrency, min_start_interval_ms)?;
    if let Some(rpm_limit) = rpm_limit {
        validate_rpm_limit("request_rpm_limit", rpm_limit)?;
    }
    Ok(())
}

fn normalize_upstream(value: &str) -> Result<core_store::CursorUpstream, AdminHttpError> {
    core_store::CursorUpstream::from_storage_str(value)
        .ok_or_else(|| bad_request("upstream_provider must be one of: cursor, grok"))
}

fn normalize_auth_json(
    mut value: serde_json::Value,
    upstream_provider: Option<core_store::CursorUpstream>,
) -> Result<String, AdminHttpError> {
    if !value.is_object() {
        return Err(bad_request("auth_json must be a JSON object"));
    }
    let has_access_token = ["accessToken", "access_token", "access"]
        .into_iter()
        .any(|field| {
            value
                .get(field)
                .and_then(serde_json::Value::as_str)
                .is_some_and(|token| !token.trim().is_empty())
        });
    if !has_access_token {
        return Err(bad_request("auth_json must contain accessToken, access_token, or access"));
    }
    if upstream_provider == Some(core_store::CursorUpstream::Grok) {
        let object = value
            .as_object_mut()
            .expect("auth_json object checked above");
        let issuer = object
            .get("issuer")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or("https://auth.x.ai")
            .to_string();
        if issuer != "https://auth.x.ai" {
            return Err(bad_request("Grok auth_json issuer must be https://auth.x.ai"));
        }
        let client_id = object
            .get("client_id")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or("b1a00492-073a-47ea-816f-4c329264a828")
            .to_string();
        if client_id != "b1a00492-073a-47ea-816f-4c329264a828" {
            return Err(bad_request("Grok auth_json client_id is unsupported"));
        }
        object.insert("issuer".into(), serde_json::Value::String(issuer));
        object.insert("client_id".into(), serde_json::Value::String(client_id));
    }
    serde_json::to_string(&value)
        .map_err(|_| internal_error("Failed to encode Cursor account auth"))
}

fn normalize_present_optional_string(value: Option<Option<String>>) -> Option<Option<String>> {
    value.map(|value| value.and_then(|value| normalize_optional_string(&value)))
}

fn summarize_accounts(
    accounts: &[core_store::AdminCursorAccount],
) -> core_store::AdminAccountsSummary {
    let mut summary = core_store::AdminAccountsSummary::default();
    for account in accounts {
        summary.total += 1;
        match account.status.as_str() {
            KEY_STATUS_ACTIVE => summary.active_count += 1,
            KEY_STATUS_DISABLED => summary.disabled_count += 1,
            "unavailable" => summary.unavailable_count += 1,
            _ => {},
        }
    }
    summary
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use llm_access_core::store::{
        EmptyAdminAccountGroupStore, EmptyAdminAccountUsageStore, EmptyAdminConfigStore,
        EmptyAdminCursorAccountStore, EmptyAdminKeyStore,
    };
    use tower::ServiceExt;

    use super::*;

    fn empty_state() -> CursorAdminState {
        CursorAdminState::new(
            Arc::new(EmptyAdminConfigStore),
            Arc::new(EmptyAdminKeyStore),
            Arc::new(EmptyAdminAccountGroupStore),
            Arc::new(EmptyAdminAccountUsageStore),
            Arc::new(EmptyAdminCursorAccountStore),
        )
    }

    #[tokio::test]
    async fn router_serves_cursor_inventory_locally() {
        let response = router(empty_state())
            .oneshot(
                Request::builder()
                    .uri("/admin/cursor-gateway/accounts")
                    .header("host", "localhost")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[test]
    fn account_create_defaults_to_cursor_upstream() {
        let request =
            serde_json::from_value::<CreateAdminCursorAccountRequest>(serde_json::json!({
                "name": "cursor-a",
                "auth_json": {"accessToken": "access-a"}
            }))
            .expect("request");
        let account = normalize_new_account(request).expect("account");
        assert_eq!(account.upstream_provider, core_store::CursorUpstream::Cursor);
    }

    #[test]
    fn grok_account_create_normalizes_canonical_oauth_metadata() {
        let request =
            serde_json::from_value::<CreateAdminCursorAccountRequest>(serde_json::json!({
                "name": "grok-a",
                "upstream_provider": "grok",
                "auth_json": {"access": "access-a", "refresh": "refresh-a"}
            }))
            .expect("request");
        let account = normalize_new_account(request).expect("account");
        assert_eq!(account.upstream_provider, core_store::CursorUpstream::Grok);
        let auth: serde_json::Value = serde_json::from_str(&account.auth_json).expect("auth json");
        assert_eq!(auth["issuer"], "https://auth.x.ai");
        assert_eq!(auth["client_id"], "b1a00492-073a-47ea-816f-4c329264a828");
    }

    #[test]
    fn grok_account_create_rejects_noncanonical_issuer() {
        let request =
            serde_json::from_value::<CreateAdminCursorAccountRequest>(serde_json::json!({
                "name": "grok-a",
                "upstream_provider": "grok",
                "auth_json": {"access": "access-a", "issuer": "https://example.com"}
            }))
            .expect("request");
        let error = normalize_new_account(request).expect_err("issuer must be rejected");
        assert!(error.message.contains("issuer"));
    }

    #[test]
    fn grok_account_patch_keeps_provider_specific_auth_validation() {
        let request = serde_json::from_value::<PatchAdminCursorAccountRequest>(serde_json::json!({
            "auth_json": {"access": "access-a", "issuer": "https://example.com"}
        }))
        .expect("request");
        let error = normalize_account_patch(request, core_store::CursorUpstream::Grok)
            .expect_err("issuer must be rejected on credential replacement");
        assert!(error.message.contains("issuer"));
    }
}
