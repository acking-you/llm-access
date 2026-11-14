//! Shared admin authorization, pagination, normalization, and store helpers.

use super::*;

pub(crate) async fn get_admin_kiro_account_usage(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    get_admin_account_usage(
        state.admin_account_usage_store.as_ref(),
        headers,
        ProviderType::Kiro,
        name,
    )
    .await
}

pub(crate) async fn get_admin_account_usage(
    store: &dyn core_store::AdminAccountUsageStore,
    headers: HeaderMap,
    provider_type: ProviderType,
    name: String,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let name = match normalize_account_name(&name) {
        Ok(name) => name,
        Err(response) => return response.into_response(),
    };
    match store.get_admin_account_usage(provider_type, &name).await {
        Ok(Some(usage)) => Json(usage).into_response(),
        Ok(None) => not_found("Account not found").into_response(),
        Err(_) => internal_error("Failed to load account usage").into_response(),
    }
}


pub(crate) async fn admin_key_matches_provider(
    store: &dyn core_store::AdminKeyStore,
    key_id: &str,
    provider_type: &str,
) -> bool {
    store
        .get_admin_key(key_id)
        .await
        .ok()
        .flatten()
        .is_some_and(|key| key.provider_type == provider_type)
}

pub(crate) async fn admin_key_provider(
    state: &HttpState,
    key_id: &str,
) -> anyhow::Result<Option<String>> {
    Ok(state
        .admin_key_store
        .get_admin_key(key_id)
        .await?
        .map(|key| key.provider_type))
}

pub(crate) async fn list_account_groups_for_provider(
    store: &dyn core_store::AdminAccountGroupStore,
    headers: HeaderMap,
    query: AdminListQuery,
    provider_type: &str,
    label: &str,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let page = admin_page_request(query);
    match store
        .list_admin_account_groups_page(provider_type, page)
        .await
    {
        Ok(groups) => Json(AdminAccountGroupsResponse {
            groups: groups.groups,
            total: groups.total,
            limit: groups.limit,
            offset: groups.offset,
            has_more: groups.has_more,
            generated_at: now_ms(),
        })
        .into_response(),
        Err(_) => internal_error(&format!("Failed to list {label} account groups")).into_response(),
    }
}

pub(crate) async fn list_account_group_options_for_provider(
    store: &dyn core_store::AdminAccountGroupStore,
    headers: HeaderMap,
    provider_type: &str,
    label: &str,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match store.list_admin_account_group_options(provider_type).await {
        Ok(options) => Json(AdminAccountGroupOptionsResponse {
            options,
            generated_at: now_ms(),
        })
        .into_response(),
        Err(_) => {
            internal_error(&format!("Failed to list {label} account group options")).into_response()
        },
    }
}

pub(crate) async fn create_account_group_for_provider(
    store: &dyn core_store::AdminAccountGroupStore,
    headers: HeaderMap,
    request: CreateLlmGatewayAccountGroupRequest,
    provider_type: &str,
    id_prefix: &str,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let name = match normalize_name(&request.name) {
        Ok(name) => name,
        Err(response) => return response.into_response(),
    };
    let account_names = match normalize_account_names(request.account_names) {
        Ok(Some(names)) => names,
        Ok(None) => return bad_request("account_names must not be empty").into_response(),
        Err(response) => return response.into_response(),
    };
    let group = NewAdminAccountGroup {
        id: generate_id(id_prefix),
        provider_type: provider_type.to_string(),
        name,
        account_names,
        created_at_ms: now_ms(),
    };
    match store.create_admin_account_group(group).await {
        Ok(group) => Json(group).into_response(),
        Err(_) => internal_error("Failed to create account group").into_response(),
    }
}

pub(crate) async fn patch_account_group_for_provider(
    store: &dyn core_store::AdminAccountGroupStore,
    headers: HeaderMap,
    group_id: String,
    request: PatchLlmGatewayAccountGroupRequest,
    provider_type: &str,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let current_groups = match store.list_admin_account_groups(provider_type).await {
        Ok(groups) => groups,
        Err(_) => return internal_error("Failed to inspect account groups").into_response(),
    };
    if !current_groups.iter().any(|group| group.id == group_id) {
        return not_found("Account group not found").into_response();
    }
    let name = match request.name.as_deref().map(normalize_name).transpose() {
        Ok(name) => name,
        Err(response) => return response.into_response(),
    };
    let account_names = match request
        .account_names
        .map(normalize_account_names)
        .transpose()
    {
        Ok(value) => value.flatten(),
        Err(response) => return response.into_response(),
    };
    let patch = AdminAccountGroupPatch {
        name,
        account_names,
        updated_at_ms: now_ms(),
    };
    match store.patch_admin_account_group(&group_id, patch).await {
        Ok(Some(group)) => Json(group).into_response(),
        Ok(None) => not_found("Account group not found").into_response(),
        Err(_) => internal_error("Failed to update account group").into_response(),
    }
}

pub(crate) async fn delete_account_group_for_provider(
    group_store: &dyn core_store::AdminAccountGroupStore,
    key_store: &dyn core_store::AdminKeyStore,
    headers: HeaderMap,
    group_id: String,
    provider_type: &str,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let key = match key_store
        .find_admin_key_referencing_account_group(provider_type, &group_id)
        .await
    {
        Ok(key) => key,
        Err(_) => return internal_error("Failed to inspect gateway keys").into_response(),
    };
    if let Some(key) = key {
        return bad_request(&format!("account group is still referenced by key `{}`", key.name))
            .into_response();
    }
    let current_groups = match group_store.list_admin_account_groups(provider_type).await {
        Ok(groups) => groups,
        Err(_) => return internal_error("Failed to inspect account groups").into_response(),
    };
    if !current_groups.iter().any(|group| group.id == group_id) {
        return not_found("Account group not found").into_response();
    }
    match group_store.delete_admin_account_group(&group_id).await {
        Ok(Some(group)) => Json(DeleteResponse {
            deleted: true,
            id: group.id,
        })
        .into_response(),
        Ok(None) => not_found("Account group not found").into_response(),
        Err(_) => internal_error("Failed to delete account group").into_response(),
    }
}


pub(crate) fn ensure_admin_access(headers: &HeaderMap) -> Result<(), AdminHttpError> {
    if let Some(expected_token) = admin_token() {
        let provided = headers
            .get("x-admin-token")
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .unwrap_or_default();
        if provided == expected_token {
            return Ok(());
        }
    }

    let ip = extract_client_ip(headers);
    if ip == "unknown" {
        if is_local_host_header(headers) {
            return Ok(());
        }
        return Err(forbidden("Admin endpoint is local-only"));
    }
    let ip = ip
        .parse::<IpAddr>()
        .map_err(|_| forbidden("Admin endpoint is local-only"))?;
    if is_private_or_loopback_ip(ip) {
        Ok(())
    } else {
        Err(forbidden("Admin endpoint is local-only"))
    }
}

pub(crate) fn admin_token() -> Option<String> {
    std::env::var("LLM_ACCESS_ADMIN_TOKEN")
        .ok()
        .or_else(|| std::env::var("ADMIN_TOKEN").ok())
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

pub(crate) fn ensure_reset_credit_consume_access(
    headers: &HeaderMap,
    peer_addr: Option<SocketAddr>,
    expected_admin_token: Option<&str>,
) -> Result<(), AdminHttpError> {
    if let Some(expected) = expected_admin_token {
        let provided = headers
            .get("x-admin-token")
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .unwrap_or_default();
        return if provided == expected {
            Ok(())
        } else {
            Err(forbidden("Reset-credit consumption requires a valid admin token"))
        };
    }

    let has_forwarding_headers = ["forwarded", "x-forwarded-for", "x-real-ip", "cf-connecting-ip"]
        .into_iter()
        .any(|name| headers.contains_key(name));
    if peer_addr.is_some_and(|peer| peer.ip().is_loopback()) && !has_forwarding_headers {
        Ok(())
    } else {
        Err(forbidden(
            "Reset-credit consumption requires a direct loopback socket peer when no admin token \
             is configured",
        ))
    }
}

pub(crate) fn reset_credit_actor_fingerprint(
    headers: &HeaderMap,
    expected_admin_token: Option<&str>,
) -> String {
    const DOMAIN: &[u8] = b"staticflow.llm-access.reset-credit.admin-actor.v1\0";

    let provided = headers
        .get("x-admin-token")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty());
    match (expected_admin_token, provided) {
        (Some(expected), Some(provided)) if provided == expected => {
            let mut input = Vec::with_capacity(DOMAIN.len().saturating_add(provided.len()));
            input.extend_from_slice(DOMAIN);
            input.extend_from_slice(provided.as_bytes());
            format!("sha256:{}", sha256_hex(&input))
        },
        _ => "local-admin".to_string(),
    }
}

pub(crate) fn reset_credit_client_ip(
    headers: &HeaderMap,
    peer_addr: Option<SocketAddr>,
) -> Option<String> {
    let peer_ip = peer_addr?.ip();
    if peer_ip.is_loopback() {
        let forwarded = extract_client_ip(headers);
        if forwarded != "unknown" {
            return Some(forwarded);
        }
    }
    Some(peer_ip.to_string())
}

pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

pub(crate) fn admin_page_request(query: AdminListQuery) -> core_store::AdminPageRequest {
    core_store::AdminPageRequest {
        limit: query
            .limit
            .unwrap_or(DEFAULT_ADMIN_LIST_LIMIT)
            .clamp(1, MAX_ADMIN_LIST_LIMIT),
        offset: query.offset.unwrap_or(0),
    }
}

pub(crate) fn admin_kiro_account_page_request(
    query: &AdminKiroAccountListQuery,
    default_limit: usize,
) -> core_store::AdminPageRequest {
    core_store::AdminPageRequest {
        limit: query
            .limit
            .unwrap_or(default_limit)
            .clamp(1, MAX_ADMIN_LIST_LIMIT),
        offset: query.offset.unwrap_or(0),
    }
}

pub(crate) fn admin_kiro_account_page_query(
    query: &AdminKiroAccountListQuery,
) -> Result<core_store::AdminKiroAccountPageQuery, AdminHttpError> {
    let issue = match query
        .issue
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_ascii_lowercase)
    {
        Some(issue) if issue == core_store::ADMIN_KIRO_ACCOUNT_ISSUE_ABNORMAL => Some(issue),
        Some(issue) if issue == core_store::ADMIN_KIRO_ACCOUNT_ISSUE_AUTH_401 => Some(issue),
        Some(_) => return Err(bad_request("Unsupported Kiro account issue filter")),
        None => None,
    };
    Ok(core_store::AdminKiroAccountPageQuery {
        prefix: query
            .prefix
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string),
        q: query
            .q
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string),
        issue,
    })
}

pub(crate) fn generate_id(prefix: &str) -> String {
    format!("{prefix}-{}", uuid::Uuid::new_v4().simple())
}

pub(crate) fn generate_secret() -> String {
    format!("sfk_{}", uuid::Uuid::new_v4().simple())
}

pub(crate) fn generate_codex_default_environment() -> core_store::CodexDefaultEnvironment {
    // The namespace is intentionally random and account-identity-free. It is
    // model context, not a claim that the upstream account owns a host path.
    let workspace_name = format!("ws-{}", uuid::Uuid::new_v4().simple());
    core_store::CodexDefaultEnvironment::virtual_workspace(
        &workspace_name,
        DEFAULT_CODEX_ENVIRONMENT_TIMEZONE,
    )
    .expect("generated Codex workspace must satisfy the default environment schema")
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    format!("{:x}", hasher.finalize())
}

pub(crate) fn normalize_codex_client_version(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_CODEX_CLIENT_VERSION_LEN {
        return None;
    }
    if !trimmed
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-' | '_'))
    {
        return None;
    }
    Some(trimmed.to_string())
}

pub(crate) fn normalize_review_queue_query(
    request: ListReviewQueueRequest,
) -> core_store::AdminReviewQueueQuery {
    core_store::AdminReviewQueueQuery {
        status: request
            .status
            .and_then(|status| normalize_optional_string(&status)),
        limit: request
            .limit
            .unwrap_or(DEFAULT_ADMIN_REVIEW_QUEUE_LIMIT)
            .clamp(1, MAX_ADMIN_REVIEW_QUEUE_LIMIT),
        offset: request.offset.unwrap_or(0),
    }
}

pub(crate) fn normalize_key_patch(
    request: PatchLlmGatewayKeyRequest,
) -> Result<AdminKeyPatch, AdminHttpError> {
    let name = match request.name.as_deref() {
        Some(raw) => Some(normalize_name(raw)?),
        None => None,
    };
    let status = match request.status.as_deref() {
        Some(raw) => Some(normalize_status(raw)?),
        None => None,
    };
    if let Some(limit) = request.quota_billable_limit {
        validate_i64_backed_u64("quota_billable_limit", limit)?;
    }
    let route_strategy = match request.route_strategy.as_deref() {
        Some(raw) => Some(normalize_route_strategy_input(raw)?),
        None => None,
    };
    let account_group_id = request
        .account_group_id
        .as_deref()
        .map(normalize_optional_string);
    let fixed_account_name = request
        .fixed_account_name
        .as_deref()
        .map(normalize_optional_string);
    let auto_account_names = request.auto_account_names.map(normalize_auto_account_names);
    let preferred_pool_strategy = request
        .preferred_pool_strategy
        .as_deref()
        .map(normalize_kiro_pool_strategy_input)
        .transpose()?;
    let kiro_anthropic_upstream_pool_mode = request
        .kiro_anthropic_upstream_pool_mode
        .as_deref()
        .map(normalize_anthropic_upstream_pool_mode_input)
        .transpose()?;
    let kiro_model_group_preferences = request
        .kiro_model_group_preferences
        .map(core_store::normalize_kiro_model_group_preferences);
    let kiro_model_channel_preferences = request
        .kiro_model_channel_preferences
        .map(core_store::normalize_kiro_model_channel_preferences);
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
    validate_codex_request_limit_inputs(
        request_max_concurrency.flatten(),
        request_min_start_interval_ms.flatten(),
    )?;
    if let Some(Some(raw)) = request.kiro_cache_policy_override_json.as_ref() {
        parse_kiro_cache_policy_override_json(raw)
            .map_err(|_| bad_request("kiro_cache_policy_override_json is invalid"))?;
    }
    let kiro_billable_model_multipliers_override_json =
        match request.kiro_billable_model_multipliers_override_json {
            Some(Some(raw)) => {
                let normalized = parse_kiro_billable_model_multipliers_json(&raw)
                    .and_then(|value| serde_json::to_string(&value).map_err(Into::into))
                    .map_err(|_| {
                        bad_request("kiro_billable_model_multipliers_override_json is invalid")
                    })?;
                Some(Some(normalized))
            },
            Some(None) => Some(None),
            None => None,
        };
    let codex_image_standalone_generation_enabled = request
        .codex_image_standalone_generation_enabled
        .or(request.codex_image_generation_enabled);
    let kiro_policy_fallback_model = request
        .kiro_policy_fallback_model
        .as_deref()
        .map(normalize_kiro_policy_fallback_model)
        .transpose()?;
    if request
        .cursor_cache_hit_rate_bps
        .is_some_and(|rate| rate > 10_000)
    {
        return Err(bad_request("cursor_cache_hit_rate_bps must be between 0 and 10000"));
    }
    Ok(AdminKeyPatch {
        cursor_cache_hit_rate_bps: request.cursor_cache_hit_rate_bps,
        reasoning_effort: request.reasoning_effort,
        reasoning_mode: request.reasoning_mode,
        name,
        status,
        public_visible: request.public_visible,
        quota_billable_limit: request.quota_billable_limit,
        route_strategy,
        account_group_id,
        fixed_account_name,
        auto_account_names,
        preferred_pool_strategy,
        kiro_anthropic_upstream_pool_mode,
        model_name_map: request.model_name_map.map(Some),
        kiro_model_group_preferences,
        kiro_model_channel_preferences,
        request_max_concurrency,
        request_min_start_interval_ms,
        moderation_enabled: request.moderation_enabled,
        moderation_fallback_enabled: request.moderation_fallback_enabled,
        codex_fallback: request
            .codex_fallback
            .map(|config| config.normalize().map_err(bad_request))
            .transpose()?,
        codex_fast_enabled: request.codex_fast_enabled,
        codex_fast_mode: request.codex_fast_mode,
        codex_responses_lite_enabled: request.codex_responses_lite_enabled,
        codex_strip_encrypted_content: request.codex_strip_encrypted_content,
        codex_full_request_logging_enabled: request.codex_full_request_logging_enabled,
        codex_account_rpm_exempt: request.codex_account_rpm_exempt,
        codex_strict_session_rejection_enabled: request.codex_strict_session_rejection_enabled,
        codex_image_generation_enabled: request.codex_image_generation_enabled,
        codex_image_standalone_generation_enabled,
        codex_image_direct_generation_enabled: request.codex_image_direct_generation_enabled,
        kiro_request_validation_enabled: request.kiro_request_validation_enabled,
        kiro_cache_estimation_enabled: request.kiro_cache_estimation_enabled,
        kiro_zero_cache_debug_enabled: request.kiro_zero_cache_debug_enabled,
        kiro_full_request_logging_enabled: request.kiro_full_request_logging_enabled,
        kiro_policy_fallback_enabled: request.kiro_policy_fallback_enabled,
        kiro_policy_fallback_model,
        kiro_remote_media_resolution_enabled: request.kiro_remote_media_resolution_enabled,
        kiro_latency_routing_enabled: request.kiro_latency_routing_enabled,
        kiro_thinking_guard_enabled: request.kiro_thinking_guard_enabled,
        kiro_context_compaction_enabled: request.kiro_context_compaction_enabled,
        kiro_claude_auto_approve_enabled: request.kiro_claude_auto_approve_enabled,
        kiro_image_pruning_enabled: request.kiro_image_pruning_enabled,
        kiro_low_load_routing_enabled: request.kiro_low_load_routing_enabled,
        kiro_cache_policy_override_json: request.kiro_cache_policy_override_json,
        kiro_billable_model_multipliers_override_json,
        updated_at_ms: now_ms(),
    })
}

pub(crate) fn normalize_name(raw: &str) -> Result<String, AdminHttpError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        Err(bad_request("name is required"))
    } else {
        Ok(trimmed.to_string())
    }
}

pub(crate) fn normalize_status(raw: &str) -> Result<String, AdminHttpError> {
    let trimmed = raw.trim();
    if matches!(trimmed, KEY_STATUS_ACTIVE | KEY_STATUS_DISABLED) {
        Ok(trimmed.to_string())
    } else {
        Err(bad_request("status must be `active` or `disabled`"))
    }
}

pub(crate) fn normalize_route_strategy_input(raw: &str) -> Result<Option<String>, AdminHttpError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    match trimmed {
        "auto" | "fixed" => Ok(Some(trimmed.to_string())),
        _ => Err(bad_request("route_strategy must be `auto` or `fixed`")),
    }
}

pub(crate) fn validate_provider_type(provider_type: &str) -> Result<(), AdminHttpError> {
    match provider_type {
        PROVIDER_CODEX
        | PROVIDER_KIRO
        | PROVIDER_CURSOR
        | core_store::PROVIDER_ANTIGRAVITY
        | core_store::PROVIDER_OPENCODE => Ok(()),
        _ => Err(bad_request(
            "provider_type must be `codex`, `kiro`, `cursor`, `antigravity`, or `opencode`",
        )),
    }
}

pub(crate) fn normalize_optional_string(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

pub(crate) fn normalize_optional_string_option(raw: Option<&str>) -> Option<String> {
    raw.and_then(normalize_optional_string)
}

pub(crate) fn normalize_account_name(raw: &str) -> Result<String, AdminHttpError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(bad_request("account name is required"));
    }
    if trimmed.len() > 64 {
        return Err(bad_request("account name must be 64 characters or fewer"));
    }
    if !trimmed
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_')
    {
        return Err(bad_request(
            "account name must contain only ASCII letters, digits, hyphens, or underscores",
        ));
    }
    Ok(trimmed.to_string())
}

pub(crate) fn normalize_account_names(
    values: Vec<String>,
) -> Result<Option<Vec<String>>, AdminHttpError> {
    let mut names = values
        .into_iter()
        .map(|value| normalize_account_name(&value))
        .collect::<Result<Vec<_>, _>>()?;
    names.sort();
    names.dedup();
    if names.is_empty() {
        Ok(None)
    } else {
        Ok(Some(names))
    }
}

pub(crate) fn normalize_auto_account_names(values: Vec<String>) -> Option<Vec<String>> {
    let mut names = values
        .into_iter()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .collect::<Vec<_>>();
    names.sort();
    names.dedup();
    if names.is_empty() {
        None
    } else {
        Some(names)
    }
}

pub(crate) fn normalize_proxy_mode(raw: &str) -> Result<String, AdminHttpError> {
    let trimmed = raw.trim();
    match trimmed {
        "inherit" | "fixed" | "none" => Ok(trimmed.to_string()),
        "direct" => Ok("none".to_string()),
        _ => Err(bad_request("proxy_mode must be `inherit`, `fixed`, or `none`")),
    }
}

pub(crate) fn validate_rpm_limit(field: &str, value: u64) -> Result<(), AdminHttpError> {
    if value == 0 {
        return Err(bad_request(&format!("{field} must be greater than zero")));
    }
    validate_i64_backed_u64(field, value)
}

pub(crate) fn validate_codex_request_limit_inputs(
    request_max_concurrency: Option<u64>,
    request_min_start_interval_ms: Option<u64>,
) -> Result<(), AdminHttpError> {
    if let Some(value) = request_max_concurrency {
        if value == 0 || value > MAX_CODEX_KEY_REQUEST_MAX_CONCURRENCY {
            return Err(bad_request("request_max_concurrency is out of range"));
        }
    }
    if let Some(value) = request_min_start_interval_ms {
        if value > MAX_CODEX_KEY_REQUEST_MIN_START_INTERVAL_MS {
            return Err(bad_request("request_min_start_interval_ms is out of range"));
        }
    }
    Ok(())
}

pub(crate) fn validate_codex_image_generation_max_concurrency(
    value: u64,
) -> Result<(), AdminHttpError> {
    if value == 0 || value > MAX_CODEX_KEY_REQUEST_MAX_CONCURRENCY {
        return Err(bad_request("codex_image_generation_max_concurrency is out of range"));
    }
    Ok(())
}

pub(crate) fn validate_i64_backed_u64(field: &str, value: u64) -> Result<(), AdminHttpError> {
    if value <= i64::MAX as u64 {
        Ok(())
    } else {
        Err(bad_request(&format!("{field} is out of range")))
    }
}

pub(crate) fn extract_client_ip(headers: &HeaderMap) -> String {
    parse_first_ip_from_header(headers.get("x-forwarded-for"))
        .or_else(|| parse_first_ip_from_header(headers.get("x-real-ip")))
        .or_else(|| parse_first_ip_from_header(headers.get("cf-connecting-ip")))
        .or_else(|| parse_first_ip_from_header(headers.get("x-client-ip")))
        .or_else(|| parse_ip_from_forwarded_header(headers.get("forwarded")))
        .unwrap_or_else(|| "unknown".to_string())
}

pub(crate) fn parse_first_ip_from_header(value: Option<&header::HeaderValue>) -> Option<String> {
    let raw = value?.to_str().ok()?;
    raw.split(',')
        .find_map(|part| normalize_ip_token(part.trim()))
}

pub(crate) fn parse_ip_from_forwarded_header(
    value: Option<&header::HeaderValue>,
) -> Option<String> {
    let raw = value?.to_str().ok()?;
    for segment in raw.split(',') {
        for pair in segment.split(';') {
            let (key, value) = pair.split_once('=')?;
            if key.trim().eq_ignore_ascii_case("for") {
                if let Some(ip) = normalize_ip_token(value.trim().trim_matches('"')) {
                    return Some(ip);
                }
            }
        }
    }
    None
}

pub(crate) fn normalize_ip_token(token: &str) -> Option<String> {
    let token = token.trim();
    if token.is_empty() || token.eq_ignore_ascii_case("unknown") {
        return None;
    }
    if let Ok(ip) = token.parse::<IpAddr>() {
        return Some(ip.to_string());
    }
    if let Some(host) = token
        .strip_prefix('[')
        .and_then(|value| value.split_once(']').map(|parts| parts.0))
    {
        if let Ok(ip) = host.parse::<IpAddr>() {
            return Some(ip.to_string());
        }
    }
    if let Some((host, _port)) = token.rsplit_once(':') {
        if let Ok(ip) = host.parse::<IpAddr>() {
            return Some(ip.to_string());
        }
    }
    None
}

pub(crate) fn is_local_host_header(headers: &HeaderMap) -> bool {
    let Some(raw_host) = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let host = raw_host.trim();
    if host.eq_ignore_ascii_case("localhost") || host.eq_ignore_ascii_case("[::1]") {
        return true;
    }
    if let Some(host_only) = host
        .strip_prefix('[')
        .and_then(|value| value.split_once(']').map(|parts| parts.0))
    {
        if let Ok(ip) = host_only.parse::<IpAddr>() {
            return is_private_or_loopback_ip(ip);
        }
    }
    let host_only = host
        .split_once(':')
        .map(|parts| parts.0)
        .unwrap_or(host)
        .trim();
    if host_only.eq_ignore_ascii_case("localhost") {
        return true;
    }
    host_only
        .parse::<IpAddr>()
        .map(is_private_or_loopback_ip)
        .unwrap_or(false)
}

pub(crate) fn bad_request(message: &str) -> AdminHttpError {
    AdminHttpError {
        status: StatusCode::BAD_REQUEST,
        message: message.to_string(),
    }
}

pub(crate) fn forbidden(message: &str) -> AdminHttpError {
    AdminHttpError {
        status: StatusCode::FORBIDDEN,
        message: message.to_string(),
    }
}

pub(crate) fn conflict(message: &str) -> AdminHttpError {
    AdminHttpError {
        status: StatusCode::CONFLICT,
        message: message.to_string(),
    }
}

pub(crate) fn too_many_requests(message: &str) -> AdminHttpError {
    AdminHttpError {
        status: StatusCode::TOO_MANY_REQUESTS,
        message: message.to_string(),
    }
}

pub(crate) fn not_found(message: &str) -> AdminHttpError {
    AdminHttpError {
        status: StatusCode::NOT_FOUND,
        message: message.to_string(),
    }
}

pub(crate) fn internal_error(message: &str) -> AdminHttpError {
    AdminHttpError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: message.to_string(),
    }
}
