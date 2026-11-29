//! Scoped account, key, and group administration for managed gateways.
//!
//! Cursor and Antigravity mount separate routers over shared policy stores.

use llm_access_core::store::{ManagedAccountPatch, NewManagedAccount};
#[cfg(feature = "cursor-providers")]
use llm_access_cursor_protocol::grok_reset::{grok_reset_status, GrokResetStatus};
#[cfg(feature = "cursor-providers")]
use serde_json::Value;

use super::*;

#[derive(Debug, Default, Deserialize)]
pub(crate) struct ManagedAccountListQuery {
    #[serde(default)]
    q: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    offset: Option<usize>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CreateManagedAccountRequest {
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
pub(crate) struct PatchManagedAccountRequest {
    #[serde(default)]
    auto_reset_rate_limit_enabled: Option<bool>,
    #[serde(default)]
    auto_reset_rate_limit_threshold_percent: Option<u64>,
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

#[cfg(feature = "cursor-providers")]
pub(super) fn router(state: ManagedAccountAdminState) -> axum::Router {
    axum::Router::new()
        .route("/admin/cursor-gateway/grok-reset/status", axum::routing::get(get_grok_reset_status))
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
        .route(
            "/admin/cursor-gateway/accounts/{name}/rate-limit-reset-credits",
            axum::routing::get(get_reset_credits),
        )
        .route(
            "/admin/cursor-gateway/accounts/{name}/rate-limit-reset-credits/consume",
            axum::routing::post(consume_reset_credit),
        )
        .with_state(state)
}

/// Antigravity account administration uses the same shared account policy,
/// proxy, concurrency, and usage records as Cursor while keeping a distinct
/// operator-facing route namespace.
pub(super) fn antigravity_router(state: ManagedAccountAdminState) -> axum::Router {
    axum::Router::new()
        .route("/admin/antigravity-gateway/keys", axum::routing::get(list_keys).post(create_key))
        .route(
            "/admin/antigravity-gateway/keys/{key_id}",
            axum::routing::patch(patch_key).delete(delete_key),
        )
        .route(
            "/admin/antigravity-gateway/account-groups",
            axum::routing::get(list_account_groups).post(create_account_group),
        )
        .route(
            "/admin/antigravity-gateway/account-group-options",
            axum::routing::get(list_account_group_options),
        )
        .route(
            "/admin/antigravity-gateway/account-groups/{group_id}",
            axum::routing::patch(patch_account_group).delete(delete_account_group),
        )
        .route(
            "/admin/antigravity-gateway/accounts",
            axum::routing::get(list_accounts).post(create_account),
        )
        .route(
            "/admin/antigravity-gateway/accounts/{name}",
            axum::routing::patch(patch_account).delete(delete_account),
        )
        .route(
            "/admin/antigravity-gateway/accounts/{name}/usage-rollup",
            axum::routing::get(get_account_usage),
        )
        .route(
            "/admin/antigravity-gateway/accounts/{name}/refresh-upstream",
            axum::routing::post(refresh_account_upstream),
        )
        .with_state(state)
}

/// OpenCode uses the shared key, account, group, proxy and usage controls.
pub(super) fn opencode_router(state: ManagedAccountAdminState) -> axum::Router {
    axum::Router::new()
        .route("/admin/opencode-gateway/keys", axum::routing::get(list_keys).post(create_key))
        .route(
            "/admin/opencode-gateway/keys/{key_id}",
            axum::routing::patch(patch_key).delete(delete_key),
        )
        .route(
            "/admin/opencode-gateway/account-groups",
            axum::routing::get(list_account_groups).post(create_account_group),
        )
        .route(
            "/admin/opencode-gateway/account-group-options",
            axum::routing::get(list_account_group_options),
        )
        .route(
            "/admin/opencode-gateway/account-groups/{group_id}",
            axum::routing::patch(patch_account_group).delete(delete_account_group),
        )
        .route(
            "/admin/opencode-gateway/accounts",
            axum::routing::get(list_accounts).post(create_account),
        )
        .route(
            "/admin/opencode-gateway/accounts/{name}",
            axum::routing::patch(patch_account).delete(delete_account),
        )
        .route(
            "/admin/opencode-gateway/accounts/{name}/usage-rollup",
            axum::routing::get(get_account_usage),
        )
        .with_state(state)
}

async fn list_keys(
    State(state): State<ManagedAccountAdminState>,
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
        .list_admin_keys_filtered_page(
            Some(state.scope().provider_type().as_storage_str()),
            &filter,
            page_request,
        )
        .await
    {
        Ok(page) => page,
        Err(_) => return internal_error("Failed to list managed gateway keys").into_response(),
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
    State(state): State<ManagedAccountAdminState>,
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
    if request.cursor_cache_hit_rate_bps > 10_000 {
        return bad_request("cursor_cache_hit_rate_bps must be between 0 and 10000")
            .into_response();
    }
    let key = NewAdminKey {
        kiro_context_compaction_enabled: false,
        kiro_claude_auto_approve_enabled: false,
        kiro_image_pruning_enabled: false,
        kiro_low_load_routing_enabled: true,
        codex_strip_encrypted_content: false,
        codex_fallback: Default::default(),
        cursor_cache_hit_rate_bps: request.cursor_cache_hit_rate_bps,
        reasoning_effort: request.reasoning_effort.unwrap_or_default(),
        reasoning_mode: request.reasoning_mode,
        id: generate_id(&format!("{}-key", state.scope().provider_type().as_storage_str())),
        name,
        key_hash: sha256_hex(secret.as_bytes()),
        secret,
        provider_type: state.scope().provider_type().as_storage_str().to_string(),
        protocol_family: if state.scope() == crate::AccountScope::Opencode {
            PROTOCOL_OPENAI
        } else {
            PROTOCOL_ANTHROPIC
        }
        .to_string(),
        public_visible: false,
        quota_billable_limit: request.quota_billable_limit,
        request_max_concurrency: request.request_max_concurrency,
        request_min_start_interval_ms: request.request_min_start_interval_ms,
        created_at_ms: now_ms(),
    };
    match state.admin_key_store.create_admin_key(key).await {
        Ok(key) => Json(key).into_response(),
        Err(_) => internal_error("Failed to create managed gateway key").into_response(),
    }
}

async fn patch_key(
    State(state): State<ManagedAccountAdminState>,
    headers: HeaderMap,
    Path(key_id): Path<String>,
    Json(request): Json<PatchLlmGatewayKeyRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    if !admin_key_matches_provider(
        state.admin_key_store.as_ref(),
        &key_id,
        state.scope().provider_type().as_storage_str(),
    )
    .await
    {
        return not_found("managed gateway key not found").into_response();
    }
    let patch = match normalize_key_patch_for_managed(request) {
        Ok(patch) => patch,
        Err(response) => return response.into_response(),
    };
    if let Err(error) = validate_managed_key_route(&state, &key_id, &patch).await {
        return error.into_response();
    }
    match state.admin_key_store.patch_admin_key(&key_id, patch).await {
        Ok(Some(key)) if key.provider_type == state.scope().provider_type().as_storage_str() => {
            Json(key).into_response()
        },
        Ok(_) => not_found("managed gateway key not found").into_response(),
        Err(_) => internal_error("Failed to update managed gateway key").into_response(),
    }
}

async fn delete_key(
    State(state): State<ManagedAccountAdminState>,
    headers: HeaderMap,
    Path(key_id): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    if !admin_key_matches_provider(
        state.admin_key_store.as_ref(),
        &key_id,
        state.scope().provider_type().as_storage_str(),
    )
    .await
    {
        return not_found("managed gateway key not found").into_response();
    }
    match state.admin_key_store.delete_admin_key(&key_id).await {
        Ok(Some(key)) => Json(DeleteResponse {
            deleted: true,
            id: key.id,
        })
        .into_response(),
        Ok(None) => not_found("managed gateway key not found").into_response(),
        Err(_) => internal_error("Failed to delete managed gateway key").into_response(),
    }
}

async fn list_account_groups(
    State(state): State<ManagedAccountAdminState>,
    headers: HeaderMap,
    Query(query): Query<AdminListQuery>,
) -> Response {
    list_account_groups_for_provider(
        state.admin_account_group_store.as_ref(),
        headers,
        query,
        state.scope().provider_type().as_storage_str(),
        "managed gateway",
    )
    .await
}

async fn list_account_group_options(
    State(state): State<ManagedAccountAdminState>,
    headers: HeaderMap,
) -> Response {
    list_account_group_options_for_provider(
        state.admin_account_group_store.as_ref(),
        headers,
        state.scope().provider_type().as_storage_str(),
        "managed gateway",
    )
    .await
}

async fn create_account_group(
    State(state): State<ManagedAccountAdminState>,
    headers: HeaderMap,
    Json(request): Json<CreateLlmGatewayAccountGroupRequest>,
) -> Response {
    if let Err(error) = ensure_admin_access(&headers) {
        return error.into_response();
    }
    if let Err(error) = validate_managed_account_names(&state, &request.account_names).await {
        return error.into_response();
    }
    create_account_group_for_provider(
        state.admin_account_group_store.as_ref(),
        headers,
        request,
        state.scope().provider_type().as_storage_str(),
        &format!("{}-group", state.scope().provider_type().as_storage_str()),
    )
    .await
}

async fn patch_account_group(
    State(state): State<ManagedAccountAdminState>,
    headers: HeaderMap,
    Path(group_id): Path<String>,
    Json(request): Json<PatchLlmGatewayAccountGroupRequest>,
) -> Response {
    if let Err(error) = ensure_admin_access(&headers) {
        return error.into_response();
    }
    if let Err(error) =
        validate_managed_account_names(&state, request.account_names.as_deref().unwrap_or(&[]))
            .await
    {
        return error.into_response();
    }
    if let Some(names) = &request.account_names {
        let count = names
            .iter()
            .map(|name| name.trim())
            .filter(|name| !name.is_empty())
            .collect::<std::collections::BTreeSet<_>>()
            .len();
        if count != 1 {
            let keys = match state.admin_key_store.list_admin_keys().await {
                Ok(keys) => keys,
                Err(_) => {
                    return internal_error("Failed to validate group key bindings").into_response();
                },
            };
            if keys.iter().any(|key| {
                key.provider_type == state.scope().provider_type().as_storage_str()
                    && key.account_group_id.as_deref() == Some(&group_id)
                    && key.route_strategy.as_deref() == Some("fixed")
            }) {
                return bad_request(
                    "a group used by fixed routing must retain exactly one account",
                )
                .into_response();
            }
        }
    }
    patch_account_group_for_provider(
        state.admin_account_group_store.as_ref(),
        headers,
        group_id,
        request,
        state.scope().provider_type().as_storage_str(),
    )
    .await
}

async fn delete_account_group(
    State(state): State<ManagedAccountAdminState>,
    headers: HeaderMap,
    Path(group_id): Path<String>,
) -> Response {
    delete_account_group_for_provider(
        state.admin_account_group_store.as_ref(),
        state.admin_key_store.as_ref(),
        headers,
        group_id,
        state.scope().provider_type().as_storage_str(),
    )
    .await
}

async fn list_accounts(
    State(state): State<ManagedAccountAdminState>,
    headers: HeaderMap,
    Query(query): Query<ManagedAccountListQuery>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let mut accounts = match state.managed_account_store.list_managed_accounts().await {
        Ok(accounts) => accounts,
        Err(_) => return internal_error("Failed to list Cursor accounts").into_response(),
    };
    accounts.retain(|account| state.scope().allows(account.upstream_provider));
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
    Json(ManagedAccountsResponse {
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
    State(state): State<ManagedAccountAdminState>,
    headers: HeaderMap,
    Json(request): Json<CreateManagedAccountRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let mut request = request;
    if state.scope() == crate::AccountScope::Antigravity {
        request.upstream_provider = Some("antigravity".into());
    }
    if state.scope() == crate::AccountScope::Opencode {
        request.upstream_provider = Some("opencode".into());
    }
    let account = match normalize_new_account(request) {
        Ok(account) => account,
        Err(response) => return response.into_response(),
    };
    if !state.scope().allows(account.upstream_provider) {
        return bad_request("account provider does not belong to this gateway").into_response();
    }
    match state
        .managed_account_store
        .create_managed_account(account)
        .await
    {
        Ok(account) => refresh_changed_account(&state, account).await,
        Err(error) => {
            tracing::warn!(%error, "failed to create Cursor account");
            internal_error("Failed to create Cursor account").into_response()
        },
    }
}

async fn patch_account(
    State(state): State<ManagedAccountAdminState>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Json(request): Json<PatchManagedAccountRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let refresh_upstream = request.auth_json.is_some()
        || request.proxy_mode.is_some()
        || request.proxy_config_id.is_some();
    let upstream_provider = match state.managed_account_store.get_managed_account(&name).await {
        Ok(Some(account)) => account.upstream_provider,
        Ok(None) => return not_found("Cursor account not found").into_response(),
        Err(error) => {
            tracing::warn!(%error, account_name = %name, "failed to load Cursor account");
            return internal_error("Failed to load Cursor account").into_response();
        },
    };
    if !state.scope().allows(upstream_provider) {
        return not_found("Managed account not found").into_response();
    }
    let patch = match normalize_account_patch(request, upstream_provider) {
        Ok(patch) => patch,
        Err(response) => return response.into_response(),
    };
    match state
        .managed_account_store
        .patch_managed_account(&name, patch)
        .await
    {
        Ok(Some(account)) if refresh_upstream => refresh_changed_account(&state, account).await,
        Ok(Some(account)) => Json(account).into_response(),
        Ok(None) => not_found("Cursor account not found").into_response(),
        Err(error) => {
            tracing::warn!(%error, account_name = %name, "failed to patch Cursor account");
            internal_error("Failed to update Cursor account").into_response()
        },
    }
}

/// A persisted account remains available even when its upstream snapshot fails.
async fn refresh_changed_account(
    state: &ManagedAccountAdminState,
    account: core_store::ManagedAccount,
) -> Response {
    if account.upstream_provider == core_store::ManagedAccountProvider::Opencode {
        return Json(account).into_response();
    }
    match refresh_with_auto_reset(state, &account.name).await {
        Ok(account) => Json(account).into_response(),
        Err(error) => {
            tracing::warn!(%error, account_name = %account.name, "Cursor account saved but upstream refresh failed");
            match state
                .managed_account_store
                .get_managed_account(&account.name)
                .await
            {
                Ok(Some(account)) => Json(account).into_response(),
                _ => Json(account).into_response(),
            }
        },
    }
}

async fn delete_account(
    State(state): State<ManagedAccountAdminState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match state.managed_account_store.get_managed_account(&name).await {
        Ok(Some(account)) if state.scope().allows(account.upstream_provider) => {},
        Ok(Some(_)) | Ok(None) => return not_found("Managed account not found").into_response(),
        Err(error) => {
            tracing::warn!(%error, account_name = %name, "failed to load managed account");
            return internal_error("Failed to load managed account").into_response();
        },
    }
    match state
        .managed_account_store
        .delete_managed_account(&name)
        .await
    {
        Ok(Some(account)) => Json(DeleteResponse {
            deleted: true,
            id: account.name,
        })
        .into_response(),
        Ok(None) => not_found("Managed account not found").into_response(),
        Err(error) => {
            tracing::warn!(%error, account_name = %name, "failed to delete managed account");
            internal_error("Failed to delete managed account").into_response()
        },
    }
}

async fn get_account_usage(
    State(state): State<ManagedAccountAdminState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    match state.managed_account_store.get_managed_account(&name).await {
        Ok(Some(account)) if state.scope().allows(account.upstream_provider) => {},
        Ok(Some(_)) | Ok(None) => return not_found("Managed account not found").into_response(),
        Err(error) => {
            tracing::warn!(%error, account_name = %name, "failed to load managed account usage target");
            return internal_error("Failed to load managed account").into_response();
        },
    }
    get_admin_account_usage(
        state.admin_account_usage_store.as_ref(),
        headers,
        state.scope().provider_type(),
        name,
    )
    .await
}

async fn refresh_account_upstream(
    State(state): State<ManagedAccountAdminState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match state.managed_account_store.get_managed_account(&name).await {
        Ok(Some(account)) if state.scope().allows(account.upstream_provider) => {},
        Ok(Some(_)) | Ok(None) => return not_found("Managed account not found").into_response(),
        Err(error) => {
            tracing::warn!(%error, account_name = %name, "failed to load managed account");
            return internal_error("Failed to load managed account").into_response();
        },
    }
    match refresh_with_auto_reset(&state, &name).await {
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

async fn validate_managed_account_names(
    state: &ManagedAccountAdminState,
    names: &[String],
) -> Result<(), AdminHttpError> {
    for name in names {
        if state
            .managed_account_store
            .get_managed_account(name.trim())
            .await
            .map_err(|_| internal_error("Failed to validate account binding"))?
            .is_none()
        {
            return Err(bad_request("account binding must belong to this gateway account pool"));
        }
    }
    Ok(())
}

async fn validate_managed_key_route(
    state: &ManagedAccountAdminState,
    key_id: &str,
    patch: &AdminKeyPatch,
) -> Result<(), AdminHttpError> {
    // Status/quota edits must remain usable even if an old route needs repair.
    if patch.route_strategy.is_none()
        && patch.account_group_id.is_none()
        && patch.fixed_account_name.is_none()
        && patch.auto_account_names.is_none()
        && patch.status.as_deref() != Some("active")
    {
        return Ok(());
    }
    let key = state
        .admin_key_store
        .get_admin_key(key_id)
        .await
        .map_err(|_| internal_error("Failed to load key route"))?
        .ok_or_else(|| not_found("managed gateway key not found"))?;
    let strategy = patch
        .route_strategy
        .as_ref()
        .unwrap_or(&key.route_strategy)
        .as_deref()
        .unwrap_or("auto");
    let group_id = patch
        .account_group_id
        .as_ref()
        .unwrap_or(&key.account_group_id);
    if let Some(id) = group_id {
        let groups = state
            .admin_account_group_store
            .list_admin_account_groups(state.scope().provider_type().as_storage_str())
            .await
            .map_err(|_| internal_error("Failed to validate account group"))?;
        let group = groups
            .iter()
            .find(|group| &group.id == id)
            .ok_or_else(|| bad_request("account group must belong to this gateway"))?;
        if strategy == "fixed" && group.account_names.len() != 1 {
            return Err(bad_request("fixed routing requires exactly one account in the group"));
        }
    } else if strategy == "fixed" {
        let fixed = patch
            .fixed_account_name
            .as_ref()
            .unwrap_or(&key.fixed_account_name)
            .as_ref()
            .ok_or_else(|| bad_request("fixed routing requires an account or account group"))?;
        validate_managed_account_names(state, std::slice::from_ref(fixed)).await?;
    }
    if let Some(Some(names)) = &patch.auto_account_names {
        validate_managed_account_names(state, names).await?;
    }
    if let Some(Some(name)) = &patch.fixed_account_name {
        validate_managed_account_names(state, std::slice::from_ref(name)).await?;
    }
    Ok(())
}

fn normalize_key_patch_for_managed(
    mut request: PatchLlmGatewayKeyRequest,
) -> Result<AdminKeyPatch, AdminHttpError> {
    // Managed gateways share key route, quota, limits, moderation, and full
    // request logging fields. Other Codex/Kiro-only switches are intentionally
    // ignored instead of creating a parallel key schema for this adapter.
    request.codex_fallback = None;
    request.public_visible = None;
    request.preferred_pool_strategy = None;
    request.kiro_anthropic_upstream_pool_mode = None;
    request.model_name_map = None;
    request.kiro_model_group_preferences = None;
    request.kiro_model_channel_preferences = None;
    request.codex_fast_enabled = None;
    request.codex_fast_mode = None;
    request.codex_responses_lite_enabled = None;
    request.codex_strip_encrypted_content = None;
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
    request.moderation_fallback_enabled = None;
    request.kiro_remote_media_resolution_enabled = None;
    request.kiro_latency_routing_enabled = None;
    request.kiro_thinking_guard_enabled = None;
    request.kiro_context_compaction_enabled = None;
    request.kiro_claude_auto_approve_enabled = None;
    request.kiro_image_pruning_enabled = None;
    request.kiro_low_load_routing_enabled = None;
    request.kiro_cache_policy_override_json = None;
    request.kiro_billable_model_multipliers_override_json = None;
    normalize_key_patch(request)
}

pub(crate) fn normalize_new_account(
    request: CreateManagedAccountRequest,
) -> Result<NewManagedAccount, AdminHttpError> {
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
    Ok(NewManagedAccount {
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
    request: PatchManagedAccountRequest,
    upstream_provider: core_store::ManagedAccountProvider,
) -> Result<ManagedAccountPatch, AdminHttpError> {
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
    if request.auto_reset_rate_limit_enabled.is_some()
        || request.auto_reset_rate_limit_threshold_percent.is_some()
    {
        if upstream_provider != core_store::ManagedAccountProvider::Grok {
            return Err(bad_request("Automatic reset is only supported for Grok Build accounts"));
        }
        if request
            .auto_reset_rate_limit_threshold_percent
            .is_some_and(|threshold| !(1..=100).contains(&threshold))
        {
            return Err(bad_request("Automatic reset threshold must be between 1 and 100"));
        }
    }
    Ok(ManagedAccountPatch {
        auto_reset_rate_limit_enabled: request.auto_reset_rate_limit_enabled,
        auto_reset_rate_limit_threshold_percent: request.auto_reset_rate_limit_threshold_percent,
        expected_auth_json: None,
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

fn normalize_upstream(value: &str) -> Result<core_store::ManagedAccountProvider, AdminHttpError> {
    core_store::ManagedAccountProvider::from_storage_str(value).ok_or_else(|| {
        bad_request(
            "upstream_provider must be one of: cursor, grok, grok_bot, antigravity, opencode",
        )
    })
}

fn normalize_auth_json(
    mut value: serde_json::Value,
    upstream_provider: Option<core_store::ManagedAccountProvider>,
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
    if upstream_provider == Some(core_store::ManagedAccountProvider::Grok) {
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

fn summarize_accounts(accounts: &[core_store::ManagedAccount]) -> core_store::AdminAccountsSummary {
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


async fn refresh_with_auto_reset(
    state: &ManagedAccountAdminState,
    name: &str,
) -> anyhow::Result<core_store::ManagedAccount> {
    #[cfg(feature = "cursor-providers")]
    if let Some(resets) = state.grok_reset_service.as_ref() {
        let grok = state
            .managed_account_store
            .get_managed_account(name)
            .await?
            .is_some_and(|account| {
                account.upstream_provider == core_store::ManagedAccountProvider::Grok
            });
        if grok {
            return resets.refresh(name, true).await;
        }
    }
    crate::managed_snapshot_refresh::refresh_account(
        state.managed_account_store.as_ref(),
        state.managed_credential_refresher.as_ref(),
        name,
    )
    .await
}

#[cfg(feature = "cursor-providers")]
fn reset_service_status(status: GrokResetStatus) -> Value {
    serde_json::json!({"state": status, "callable": status.is_available(), "message": status.message()})
}

#[cfg(feature = "cursor-providers")]
async fn get_grok_reset_status(headers: HeaderMap) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    Json(reset_service_status(grok_reset_status().await)).into_response()
}

#[cfg(feature = "cursor-providers")]
fn unavailable_reset_inventory(status: GrokResetStatus) -> Response {
    Json(serde_json::json!({"reset_service": reset_service_status(status), "available_count": null, "credits": []})).into_response()
}

#[cfg(feature = "cursor-providers")]
async fn get_reset_credits(
    State(state): State<ManagedAccountAdminState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let status = grok_reset_status().await;
    if !status.is_available() {
        return unavailable_reset_inventory(status);
    }
    let Some(resets) = state.grok_reset_service.as_ref() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let account = match resets.refresh(&name, false).await {
        Ok(account) => account,
        Err(error) => {
            tracing::warn!(%error, account_name = %name, "Grok reset inventory refresh failed");
            return AdminHttpError {
                status: StatusCode::BAD_GATEWAY,
                message: "Failed to refresh Grok reset inventory".into(),
            }
            .into_response();
        },
    };
    let status = grok_reset_status().await;
    if !status.is_available() {
        return unavailable_reset_inventory(status);
    }
    let Some(inventory) = account
        .upstream_snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.reset_credits.as_ref())
    else {
        return AdminHttpError {
            status: StatusCode::BAD_GATEWAY,
            message: "Grok reset inventory is unavailable; check upstream snapshot warnings".into(),
        }
        .into_response();
    };
    let now = now_ms();
    let credits: Vec<_> = inventory.credits.iter().map(|credit| serde_json::json!({
        "id": credit.id, "status": if credit.is_available(now) { "available" } else { "expired" },
        "title": "Grok Build weekly allowance reset", "expires_at": credit.expires_at_ms,
        "granted_at": credit.granted_at_ms,
    })).collect();
    Json(serde_json::json!({"reset_service": reset_service_status(status), "available_count": inventory.credits.iter().filter(|credit| credit.is_available(now)).count(), "credits": credits})).into_response()
}

#[derive(Deserialize)]
#[cfg(feature = "cursor-providers")]
struct ConsumeGrokResetRequest {
    idempotency_key: String,
    credit_id: String,
}

#[cfg(feature = "cursor-providers")]
async fn consume_reset_credit(
    State(state): State<ManagedAccountAdminState>,
    Path(name): Path<String>,
    request: Request<Body>,
) -> Response {
    let headers = request.headers().clone();
    let peer_addr = request
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|info| info.0);
    let configured_token = admin_token();
    if let Err(response) =
        ensure_reset_credit_consume_access(&headers, peer_addr, configured_token.as_deref())
    {
        return response.into_response();
    }
    let body = match to_bytes(request.into_body(), 4096).await {
        Ok(body) => body,
        Err(_) => return bad_request("reset body exceeds 4096 bytes").into_response(),
    };
    let payload = match serde_json::from_slice::<ConsumeGrokResetRequest>(&body) {
        Ok(payload) => payload,
        Err(_) => {
            return bad_request("Grok reset requires JSON {idempotency_key, credit_id}")
                .into_response();
        },
    };
    for (value, limit) in [(&payload.idempotency_key, 128), (&payload.credit_id, 256)] {
        if value.trim().is_empty() || value.len() > limit || value.chars().any(char::is_control) {
            return bad_request("Invalid reset idempotency key or credit ID").into_response();
        }
    }
    let actor = reset_credit_actor_fingerprint(&headers, configured_token.as_deref());
    let status = grok_reset_status().await;
    if !status.is_available() {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(reset_service_status(status)))
            .into_response();
    }
    let Some(resets) = state.grok_reset_service.as_ref() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match resets
        .consume(&name, &payload.credit_id, payload.idempotency_key, actor)
        .await
    {
        Ok(result) => Json(result).into_response(),
        Err(error) => {
            tracing::warn!(%error, account_name = %name, "Grok reset could not be completed");
            let status = grok_reset_status().await;
            if !status.is_available() {
                return (StatusCode::SERVICE_UNAVAILABLE, Json(reset_service_status(status)))
                    .into_response();
            }
            AdminHttpError {
                status: StatusCode::CONFLICT,
                message: "Grok reset could not be completed; refresh allowance and card status \
                          before retrying with the same idempotency key"
                    .into(),
            }
            .into_response()
        },
    }
}

#[cfg(all(test, feature = "cursor-providers"))]
mod tests {
    use std::sync::Arc;

    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use llm_access_core::store::{
        EmptyAdminAccountGroupStore, EmptyAdminAccountUsageStore, EmptyAdminConfigStore,
        EmptyAdminKeyStore, EmptyManagedAccountStore,
    };
    use tower::ServiceExt;

    use super::*;

    fn empty_state() -> ManagedAccountAdminState {
        ManagedAccountAdminState::new(
            Arc::new(EmptyAdminConfigStore),
            Arc::new(EmptyAdminKeyStore),
            Arc::new(EmptyAdminAccountGroupStore),
            Arc::new(EmptyAdminAccountUsageStore),
            Arc::new(EmptyManagedAccountStore),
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

    #[tokio::test]
    async fn disabled_reset_routes_report_state_without_refreshing_an_account() {
        assert!(
            !llm_access_cursor_protocol::config::grok_reset_enabled(),
            "test requires default-off reset configuration"
        );
        for path in [
            "/admin/cursor-gateway/grok-reset/status",
            "/admin/cursor-gateway/accounts/missing/rate-limit-reset-credits",
        ] {
            let response = router(empty_state())
                .oneshot(
                    Request::builder()
                        .uri(path)
                        .header("host", "localhost")
                        .body(Body::empty())
                        .expect("valid reset-status test fixture"),
                )
                .await
                .expect("valid reset-status test fixture");
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = to_bytes(response.into_body(), 4096)
                .await
                .expect("valid reset-status test fixture");
            let value: Value =
                serde_json::from_slice(&bytes).expect("valid reset-status test fixture");
            let status = value.get("reset_service").unwrap_or(&value);
            assert_eq!(status["state"], "disabled");
            assert_eq!(status["callable"], false);
            if path.ends_with("rate-limit-reset-credits") {
                assert!(value["available_count"].is_null());
                assert_eq!(value["credits"], serde_json::json!([]));
            }
        }
    }

    #[tokio::test]
    async fn disabled_manual_reset_returns_503_before_claiming_or_loading_an_account() {
        if admin_token().is_some() {
            return;
        }
        let mut request = Request::builder()
            .method("POST")
            .uri("/admin/cursor-gateway/accounts/missing/rate-limit-reset-credits/consume")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"credit_id":"card","idempotency_key":"request"}"#))
            .expect("valid reset-status test fixture");
        request.extensions_mut().insert(axum::extract::ConnectInfo(
            "127.0.0.1:1234"
                .parse::<std::net::SocketAddr>()
                .expect("valid reset-status test fixture"),
        ));
        let response = router(empty_state())
            .oneshot(request)
            .await
            .expect("valid reset-status test fixture");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let value: Value = serde_json::from_slice(
            &to_bytes(response.into_body(), 4096)
                .await
                .expect("valid reset-status test fixture"),
        )
        .expect("valid reset-status test fixture");
        assert_eq!(value["state"], "disabled");
        assert_eq!(value["callable"], false);
    }

    #[tokio::test]
    async fn reset_endpoint_uses_socket_peer_and_rejects_forwarded_or_missing_peer() {
        // Environment-specific tokens are covered by the shared policy tests.
        if admin_token().is_some() {
            return;
        }
        for (peer, forwarded, expected) in [
            (None, false, StatusCode::FORBIDDEN),
            (Some("127.0.0.1:1234"), true, StatusCode::FORBIDDEN),
            (Some("127.0.0.1:1234"), false, StatusCode::BAD_REQUEST),
        ] {
            let mut request = Request::builder()
                .method("POST")
                .uri("/admin/cursor-gateway/accounts/missing/rate-limit-reset-credits/consume")
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .expect("valid reset test fixture");
            if let Some(peer) = peer {
                request.extensions_mut().insert(axum::extract::ConnectInfo(
                    peer.parse::<std::net::SocketAddr>()
                        .expect("valid reset test fixture"),
                ));
            }
            if forwarded {
                request.headers_mut().insert(
                    "x-forwarded-for",
                    "127.0.0.1".parse().expect("valid reset test fixture"),
                );
            }
            assert_eq!(
                router(empty_state())
                    .oneshot(request)
                    .await
                    .expect("valid reset test fixture")
                    .status(),
                expected
            );
        }
    }

    #[test]
    fn account_create_defaults_to_cursor_upstream() {
        let request = serde_json::from_value::<CreateManagedAccountRequest>(serde_json::json!({
            "name": "cursor-a",
            "auth_json": {"accessToken": "access-a"}
        }))
        .expect("request");
        let account = normalize_new_account(request).expect("account");
        assert_eq!(account.upstream_provider, core_store::ManagedAccountProvider::Cursor);
    }

    #[test]
    fn key_patch_preserves_full_request_logging_toggle() {
        let request = serde_json::from_value::<PatchLlmGatewayKeyRequest>(serde_json::json!({
            "codex_full_request_logging_enabled": true,
            "codex_fast_enabled": true
        }))
        .expect("request");
        let patch = normalize_key_patch_for_managed(request).expect("Cursor key patch");

        assert_eq!(patch.codex_full_request_logging_enabled, Some(true));
        assert_eq!(patch.codex_fast_enabled, None);
    }

    #[test]
    fn grok_account_create_normalizes_canonical_oauth_metadata() {
        let request = serde_json::from_value::<CreateManagedAccountRequest>(serde_json::json!({
            "name": "grok-a",
            "upstream_provider": "grok",
            "auth_json": {"access": "access-a", "refresh": "refresh-a"}
        }))
        .expect("request");
        let account = normalize_new_account(request).expect("account");
        assert_eq!(account.upstream_provider, core_store::ManagedAccountProvider::Grok);
        let auth: serde_json::Value = serde_json::from_str(&account.auth_json).expect("auth json");
        assert_eq!(auth["issuer"], "https://auth.x.ai");
        assert_eq!(auth["client_id"], "b1a00492-073a-47ea-816f-4c329264a828");
    }

    #[test]
    fn grok_account_create_rejects_noncanonical_issuer() {
        let request = serde_json::from_value::<CreateManagedAccountRequest>(serde_json::json!({
            "name": "grok-a",
            "upstream_provider": "grok",
            "auth_json": {"access": "access-a", "issuer": "https://example.com"}
        }))
        .expect("request");
        let error = normalize_new_account(request).expect_err("issuer must be rejected");
        assert!(error.message.contains("issuer"));
    }

    #[test]
    fn grok_auto_reset_policy_is_validated_and_provider_scoped() {
        for threshold in [1, 100] {
            let request = serde_json::from_value(serde_json::json!({"auto_reset_rate_limit_enabled":true,"auto_reset_rate_limit_threshold_percent":threshold})).expect("valid reset test fixture");
            let patch = normalize_account_patch(request, core_store::ManagedAccountProvider::Grok)
                .expect("valid reset test fixture");
            assert_eq!(patch.auto_reset_rate_limit_threshold_percent, Some(threshold));
        }
        for provider in [
            core_store::ManagedAccountProvider::Cursor,
            core_store::ManagedAccountProvider::GrokBot,
        ] {
            let request =
                serde_json::from_value(serde_json::json!({"auto_reset_rate_limit_enabled":true}))
                    .expect("valid reset test fixture");
            assert!(normalize_account_patch(request, provider).is_err());
        }
        for threshold in [0, 101] {
            let request = serde_json::from_value(
                serde_json::json!({"auto_reset_rate_limit_threshold_percent":threshold}),
            )
            .expect("valid reset test fixture");
            assert!(
                normalize_account_patch(request, core_store::ManagedAccountProvider::Grok).is_err()
            );
        }
    }

    #[test]
    fn grok_account_patch_keeps_provider_specific_auth_validation() {
        let request = serde_json::from_value::<PatchManagedAccountRequest>(serde_json::json!({
            "auth_json": {"access": "access-a", "issuer": "https://example.com"}
        }))
        .expect("request");
        let error = normalize_account_patch(request, core_store::ManagedAccountProvider::Grok)
            .expect_err("issuer must be rejected on credential replacement");
        assert!(error.message.contains("issuer"));
    }
}
