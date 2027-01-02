//! Kiro keys, accounts, models, cache policy, and Anthropic upstream
//! administration.

use super::*;

pub(crate) async fn list_admin_kiro_keys(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Query(query): Query<AdminKeyListQuery>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let (page_request, filter) = admin_key_page_query(query);
    let page = match state
        .admin_key_store
        .list_admin_keys_filtered_page(Some(PROVIDER_KIRO), &filter, page_request)
        .await
    {
        Ok(page) => page,
        Err(_) => return internal_error("Failed to list Kiro gateway keys").into_response(),
    };
    let config = match state.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => config,
        Err(_) => return internal_error("Failed to load llm gateway config").into_response(),
    };
    let keys = match apply_effective_kiro_cache_policies(page.keys, &config) {
        Ok(keys) => keys,
        Err(_) => return internal_error("Failed to resolve Kiro cache policy").into_response(),
    };
    let keys = match attach_kiro_candidate_credit_summaries(&state, keys).await {
        Ok(keys) => keys,
        Err(_) => {
            return internal_error("Failed to compute Kiro candidate credit summary")
                .into_response();
        },
    };
    Json(AdminKeysResponse {
        keys,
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

pub(crate) async fn create_admin_kiro_key(
    State(state): State<HttpState>,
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
    let fallback = match request.fallback.normalize() {
        Ok(config) => config,
        Err(message) => return bad_request(message).into_response(),
    };
    if let Err(error) = fallback_services::validate_graph_services(&state, &fallback).await {
        return error.into_response();
    }
    let secret = generate_secret();
    let key = NewAdminKey {
        kiro_context_compaction_enabled: request.kiro_context_compaction_enabled,
        kiro_claude_auto_approve_enabled: request.kiro_claude_auto_approve_enabled,
        kiro_image_pruning_enabled: request.kiro_image_pruning_enabled,
        kiro_low_load_routing_enabled: request.kiro_low_load_routing_enabled,
        fallback,
        cursor_cache_hit_rate_bps: 0,
        reasoning_effort: request
            .reasoning_effort
            .unwrap_or(llm_access_kiro::anthropic::DEFAULT_KIRO_REASONING_EFFORT),
        reasoning_mode: request.reasoning_mode,
        id: generate_id("kiro-key"),
        name,
        key_hash: sha256_hex(secret.as_bytes()),
        secret,
        provider_type: PROVIDER_KIRO.to_string(),
        protocol_family: PROTOCOL_ANTHROPIC.to_string(),
        public_visible: false,
        quota_billable_limit: request.quota_billable_limit,
        request_max_concurrency: None,
        request_min_start_interval_ms: None,
        created_at_ms: now_ms(),
    };
    match state.admin_key_store.create_admin_key(key).await {
        Ok(key) => match resolve_key_effective_kiro_cache_policy(&state, key).await {
            Ok(key) => Json(key).into_response(),
            Err(_) => internal_error("Failed to resolve Kiro cache policy").into_response(),
        },
        Err(_) => internal_error("Failed to create Kiro gateway key").into_response(),
    }
}

pub(crate) async fn patch_admin_kiro_key(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(key_id): Path<String>,
    Json(request): Json<PatchLlmGatewayKeyRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    if !admin_key_matches_provider(state.admin_key_store.as_ref(), &key_id, PROVIDER_KIRO).await {
        return not_found("Kiro gateway key not found").into_response();
    }
    let patch = match normalize_kiro_key_patch(request) {
        Ok(patch) => patch,
        Err(response) => return response.into_response(),
    };
    if let Some(policy) = &patch.fallback {
        if let Err(error) = fallback_services::validate_graph_services(&state, policy).await {
            return error.into_response();
        }
    }
    if let Err(response) = validate_kiro_policy_fallback_model(&state, &patch) {
        return response.into_response();
    }
    if let Err(response) = validate_kiro_model_group_preferences(&state, &patch).await {
        return response.into_response();
    }
    if let Err(response) = validate_kiro_model_channel_preferences(&state, &patch).await {
        return response.into_response();
    }
    match state.admin_key_store.patch_admin_key(&key_id, patch).await {
        Ok(Some(key)) if key.provider_type == PROVIDER_KIRO => {
            match resolve_key_effective_kiro_cache_policy(&state, key).await {
                Ok(key) => Json(key).into_response(),
                Err(_) => internal_error("Failed to resolve Kiro cache policy").into_response(),
            }
        },
        Ok(_) => not_found("Kiro gateway key not found").into_response(),
        Err(_) => internal_error("Failed to update Kiro gateway key").into_response(),
    }
}

pub(crate) fn validate_kiro_policy_fallback_model(
    state: &HttpState,
    patch: &AdminKeyPatch,
) -> Result<(), AdminHttpError> {
    let Some(model_id) = patch.kiro_policy_fallback_model.as_deref() else {
        return Ok(());
    };
    let Some(model) = state.kiro_model_registry.resolve(model_id) else {
        return Err(bad_request(&format!(
            "kiro_policy_fallback_model references unknown model `{model_id}`"
        )));
    };
    if !model.enabled {
        return Err(bad_request(&format!(
            "kiro_policy_fallback_model references disabled model `{model_id}`"
        )));
    }
    Ok(())
}

pub(crate) async fn delete_admin_kiro_key(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(key_id): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    if !admin_key_matches_provider(state.admin_key_store.as_ref(), &key_id, PROVIDER_KIRO).await {
        return not_found("Kiro gateway key not found").into_response();
    }
    match state.admin_key_store.delete_admin_key(&key_id).await {
        Ok(Some(key)) => Json(DeleteResponse {
            deleted: true,
            id: key.id,
        })
        .into_response(),
        Ok(None) => not_found("Kiro gateway key not found").into_response(),
        Err(_) => internal_error("Failed to delete Kiro gateway key").into_response(),
    }
}

pub(crate) async fn list_admin_kiro_account_groups(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Query(query): Query<AdminListQuery>,
) -> Response {
    list_account_groups_for_provider(
        state.admin_account_group_store.as_ref(),
        headers,
        query,
        PROVIDER_KIRO,
        "Kiro gateway",
    )
    .await
}

pub(crate) async fn list_admin_kiro_account_group_options(
    State(state): State<HttpState>,
    headers: HeaderMap,
) -> Response {
    list_account_group_options_for_provider(
        state.admin_account_group_store.as_ref(),
        headers,
        PROVIDER_KIRO,
        "Kiro gateway",
    )
    .await
}

pub(crate) async fn create_admin_kiro_account_group(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Json(request): Json<CreateLlmGatewayAccountGroupRequest>,
) -> Response {
    create_account_group_for_provider(
        state.admin_account_group_store.as_ref(),
        headers,
        request,
        PROVIDER_KIRO,
        "kiro-group",
    )
    .await
}

pub(crate) async fn patch_admin_kiro_account_group(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(group_id): Path<String>,
    Json(request): Json<PatchLlmGatewayAccountGroupRequest>,
) -> Response {
    patch_account_group_for_provider(
        state.admin_account_group_store.as_ref(),
        headers,
        group_id,
        request,
        PROVIDER_KIRO,
    )
    .await
}

pub(crate) async fn delete_admin_kiro_account_group(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(group_id): Path<String>,
) -> Response {
    delete_account_group_for_provider(
        state.admin_account_group_store.as_ref(),
        state.admin_key_store.as_ref(),
        headers,
        group_id,
        PROVIDER_KIRO,
    )
    .await
}


#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SecurityBriefQuery {
    day: Option<chrono::NaiveDate>,
    kind: Option<core_store::KiroSecurityKind>,
    limit: Option<usize>,
    offset: Option<usize>,
    through_id: Option<i64>,
}

/// One calendar day in the same time zone as the nightly inventory job.
/// Never fetch a directory or refresh a token to render this page.
pub(crate) async fn kiro_security_brief(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Query(query): Query<SecurityBriefQuery>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    const ZONE: i64 = 8 * 3_600_000;
    const DAY: i64 = 86_400_000;
    let today = (now_ms() + ZONE).div_euclid(DAY) * DAY - ZONE;
    let day_start_ms = query.day.map_or(today, |day| {
        day.and_time(chrono::NaiveTime::MIN)
            .and_utc()
            .timestamp_millis()
            - ZONE
    });
    if !(6 * DAY..=today).contains(&day_start_ms)
        || query.through_id.is_some_and(|id| id < 0)
        || query.offset.unwrap_or_default() > 1_000_000
    {
        return bad_request("Invalid Kiro security day or page").into_response();
    }
    let filter = core_store::KiroSecurityFilter {
        day_start_ms,
        kind: query.kind,
        through_id: query.through_id,
        page: core_store::AdminPageRequest {
            limit: query.limit.unwrap_or(25).clamp(1, 100),
            offset: query.offset.unwrap_or_default(),
        },
    };
    let result = state
        .admin_kiro_account_store
        .kiro_security_brief(filter)
        .await;
    match result {
        Ok(page) => ([(header::CACHE_CONTROL, "private, no-store")], Json(page)).into_response(),
        Err(_) => internal_error("Kiro security history is unavailable").into_response(),
    }
}

/// Project balances and scoped permissions without polling any upstream.
pub(crate) async fn kiro_credit_overview(
    State(state): State<HttpState>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let Ok(accounts) = state
        .admin_kiro_account_store
        .list_admin_kiro_accounts()
        .await
    else {
        return internal_error("Failed to read Kiro balances").into_response();
    };
    let names = accounts
        .iter()
        .filter(|a| !a.disabled)
        .map(|a| a.name.clone())
        .collect::<Vec<_>>();
    let Ok(history) = state
        .provider_state
        .route_store()
        .kiro_claude_history(&names)
        .await
    else {
        return internal_error("Failed to read Kiro catalog history").into_response();
    };
    let view = provider::claude_access::credit_overview(&accounts, history, now_ms());
    ([(axum::http::header::CACHE_CONTROL, "private, no-store")], Json(view)).into_response()
}

/// Bounded private projection. Only the linked Usage detail contains a text
/// sample.
pub(crate) async fn kiro_refusals(State(state): State<HttpState>, headers: HeaderMap) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match state.provider_state.refusal_book().page().await {
        Ok(page) => {
            ([(axum::http::header::CACHE_CONTROL, "private, no-store")], Json(page)).into_response()
        },
        Err(_) => internal_error("Failed to read Kiro refusal samples").into_response(),
    }
}

/// Read all account states, independent of review keys and routing eligibility.
/// Page projection never resolves credentials or makes an upstream request.
pub(crate) async fn list_claude_access(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Query(query): Query<AdminListQuery>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let Ok(page) = state
        .admin_kiro_account_store
        .list_admin_kiro_accounts_page(admin_page_request(query))
        .await
    else {
        return internal_error("Failed to list Kiro access").into_response();
    };
    let names = page
        .accounts
        .iter()
        .map(|a| a.name.clone())
        .collect::<Vec<_>>();
    let route_store = state.provider_state.route_store();
    let (history, absences) = tokio::join!(
        state
            .admin_account_usage_store
            .latest_account_usage(ProviderType::Kiro, &names),
        route_store.kiro_claude_history(&names),
    );
    let absence_history_available = absences.is_ok();
    let rotation = provider::claude_access::rotation::status();
    let history_available = history.is_ok();
    let accounts = provider::claude_access::rows(
        &state.provider_state,
        page.accounts,
        history.unwrap_or_default(),
        absences.unwrap_or_default(),
        &rotation,
    );
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(serde_json::json!({
            "accounts": accounts,
            "total": page.total,
            "limit": page.limit,
            "offset": page.offset,
            "has_more": page.has_more,
            "generated_at": now_ms(),
            "history_available": history_available,
            "absence_history_available": absence_history_available,
            "rotation": rotation,
            "catalog_ttl_seconds": provider::claude_access::TTL_SECONDS,
            "empty_ttl_seconds": provider::claude_access::EMPTY_SECONDS,
            "batch_size": provider::claude_access::BATCH,
        })),
    )
        .into_response()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AccessRefresh {
    accounts: Vec<String>,
    #[serde(default)]
    force: bool,
}

pub(crate) async fn refresh_claude_access(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Json(request): Json<AccessRefresh>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let mut seen = HashSet::new();
    if !(1..=provider::claude_access::BATCH).contains(&request.accounts.len())
        || request
            .accounts
            .iter()
            .any(|name| name.trim().is_empty() || name.len() > 512 || !seen.insert(name))
    {
        return bad_request("Provide a bounded list of distinct Kiro account names")
            .into_response();
    }
    // Recheck the authoritative enabled set even if the dashboard was left
    // open, or a caller submits a disabled name directly.
    let Ok(targets) = state
        .admin_kiro_account_store
        .list_kiro_status_refresh_targets()
        .await
    else {
        return internal_error("Failed to load Kiro inventory").into_response();
    };
    let enabled = targets
        .into_iter()
        .filter(|row| !row.disabled && seen.contains(&row.name))
        .map(|row| row.name)
        .collect();
    let results = provider::claude_access::refresh(
        &state.provider_state,
        &enabled,
        request.accounts,
        request.force,
    )
    .await;
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(serde_json::json!({
            "results": results,
            "generated_at": now_ms(),
        })),
    )
        .into_response()
}

pub(crate) async fn list_admin_kiro_accounts(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Query(query): Query<AdminKiroAccountListQuery>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let page_request = admin_kiro_account_page_request(&query, DEFAULT_ADMIN_LIST_LIMIT);
    let page_query = match admin_kiro_account_page_query(&query) {
        Ok(query) => query,
        Err(response) => return response.into_response(),
    };
    match state
        .admin_kiro_account_store
        .list_admin_kiro_accounts_filtered_page(&page_query, page_request)
        .await
    {
        Ok(page) => Json(AdminKiroAccountsResponse {
            accounts: page.accounts,
            summary: page.summary,
            total: page.total,
            limit: page.limit,
            offset: page.offset,
            has_more: page.has_more,
            generated_at: now_ms(),
        })
        .into_response(),
        Err(_) => internal_error("Failed to list Kiro gateway accounts").into_response(),
    }
}

pub(crate) async fn list_admin_kiro_account_statuses(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Query(query): Query<AdminKiroAccountListQuery>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let page_request = admin_kiro_account_page_request(&query, 24);
    let page_query = match admin_kiro_account_page_query(&query) {
        Ok(query) => query,
        Err(response) => return response.into_response(),
    };
    let page = match state
        .admin_kiro_account_store
        .list_admin_kiro_accounts_filtered_page(&page_query, page_request)
        .await
    {
        Ok(page) => page,
        Err(_) => return internal_error("Failed to list Kiro gateway accounts").into_response(),
    };
    Json(AdminKiroAccountStatusesResponse {
        accounts: page.accounts,
        total: page.total,
        limit: page.limit,
        offset: page.offset,
        generated_at: now_ms(),
    })
    .into_response()
}

pub(crate) async fn get_admin_kiro_cache_stats(
    State(state): State<HttpState>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let config = match state.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => config,
        Err(_) => {
            return internal_error("Failed to load llm gateway runtime config").into_response();
        },
    };
    Json(AdminKiroCacheStatsResponse {
        stats: state
            .provider_state
            .kiro_cache_stats(kiro_cache_simulation_config_from_admin_config(&config)),
        process_memory: read_current_process_memory_stats(),
        generated_at: now_ms(),
    })
    .into_response()
}

/// Live replica stats, background job samples, and LRU snapshot for Monitor.
pub(crate) async fn get_admin_dispatch_cache(
    State(_state): State<HttpState>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let Some(cache) = llm_access_store::local_dispatch_cache::LocalDispatchCache::live() else {
        return Json(serde_json::json!({
            "attached": false,
            "generated_at": now_ms(),
        }))
        .into_response();
    };
    Json(serde_json::json!({
        "attached": true,
        "stats": cache.stats(),
        "jobs": cache.job_samples(),
        "algorithm": cache.algorithm_snapshot(),
        "generated_at": now_ms(),
    }))
    .into_response()
}

pub(crate) async fn list_admin_anthropic_upstream_channels(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Query(query): Query<AdminListQuery>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let page_request = admin_page_request(query);
    match state
        .admin_anthropic_upstream_store
        .list_admin_anthropic_upstream_channels_page(page_request)
        .await
    {
        Ok(page) => Json(AdminAnthropicUpstreamChannelsResponse {
            channels: page.channels,
            total: page.total,
            limit: page.limit,
            offset: page.offset,
            has_more: page.has_more,
            generated_at: now_ms(),
        })
        .into_response(),
        Err(_) => internal_error("Failed to list Anthropic upstream channels").into_response(),
    }
}

pub(crate) async fn create_admin_anthropic_upstream_channel(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Json(request): Json<CreateAdminAnthropicUpstreamChannelRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let channel = match normalize_new_anthropic_upstream_channel(request) {
        Ok(channel) => channel,
        Err(response) => return response.into_response(),
    };
    match state
        .admin_anthropic_upstream_store
        .list_admin_anthropic_upstream_channels()
        .await
    {
        Ok(channels)
            if channels
                .iter()
                .any(|existing| existing.name == channel.name) =>
        {
            return conflict("Anthropic upstream channel already exists").into_response();
        },
        Ok(_) => {},
        Err(_) => {
            return internal_error("Failed to inspect Anthropic upstream channels").into_response();
        },
    }
    match state
        .admin_anthropic_upstream_store
        .create_admin_anthropic_upstream_channel(channel)
        .await
    {
        Ok(channel) => Json(channel).into_response(),
        Err(_) => internal_error("Failed to create Anthropic upstream channel").into_response(),
    }
}

pub(crate) async fn patch_admin_anthropic_upstream_channel(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Json(request): Json<PatchAdminAnthropicUpstreamChannelRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let name = match normalize_name(&name) {
        Ok(name) => name,
        Err(response) => return response.into_response(),
    };
    let patch = match normalize_anthropic_upstream_channel_patch(request) {
        Ok(patch) => patch,
        Err(response) => return response.into_response(),
    };
    match state
        .admin_anthropic_upstream_store
        .patch_admin_anthropic_upstream_channel(&name, patch)
        .await
    {
        Ok(Some(channel)) => Json(channel).into_response(),
        Ok(None) => not_found("Anthropic upstream channel not found").into_response(),
        Err(_) => internal_error("Failed to update Anthropic upstream channel").into_response(),
    }
}

pub(crate) async fn delete_admin_anthropic_upstream_channel(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let name = match normalize_name(&name) {
        Ok(name) => name,
        Err(response) => return response.into_response(),
    };
    match state
        .admin_anthropic_upstream_store
        .delete_admin_anthropic_upstream_channel(&name)
        .await
    {
        Ok(Some(channel)) => Json(DeleteResponse {
            deleted: true,
            id: channel.name,
        })
        .into_response(),
        Ok(None) => not_found("Anthropic upstream channel not found").into_response(),
        Err(_) => internal_error("Failed to delete Anthropic upstream channel").into_response(),
    }
}

pub(crate) async fn refresh_admin_anthropic_upstream_models(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let name = match normalize_name(&name) {
        Ok(name) => name,
        Err(response) => return response.into_response(),
    };
    let target = match state
        .admin_anthropic_upstream_store
        .load_admin_anthropic_upstream_probe_target(&name)
        .await
    {
        Ok(Some(target)) => target,
        Ok(None) => return not_found("Anthropic upstream channel not found").into_response(),
        Err(err) => {
            tracing::warn!(
                channel = %name,
                error = %err,
                "failed to load Anthropic upstream probe target"
            );
            return internal_error("Failed to load Anthropic upstream channel").into_response();
        },
    };
    let output = anthropic_upstream_probe::refresh_models(&target).await;
    let update = core_store::AdminAnthropicUpstreamModelsStatusUpdate {
        model_ids: output.model_ids.clone(),
        status: output.status.clone(),
        latency_ms: Some(output.latency_ms),
        checked_at_ms: output.checked_at_ms,
        error: output.error.clone(),
    };
    match state
        .admin_anthropic_upstream_store
        .save_admin_anthropic_upstream_models_status(&name, update)
        .await
    {
        Ok(Some(channel)) => Json(AdminAnthropicUpstreamProbeResponse {
            ok: output.status == "ok" && output.error.is_none(),
            status: output.status,
            status_code: output.status_code,
            latency_ms: output.latency_ms,
            error: output.error,
            channel,
            generated_at: now_ms(),
        })
        .into_response(),
        Ok(None) => not_found("Anthropic upstream channel not found").into_response(),
        Err(err) => {
            tracing::warn!(
                channel = %name,
                error = %err,
                "failed to save Anthropic upstream models status"
            );
            internal_error("Failed to save Anthropic upstream models status").into_response()
        },
    }
}

pub(crate) async fn test_admin_anthropic_upstream_model(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Json(request): Json<TestAdminAnthropicUpstreamChannelRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let name = match normalize_name(&name) {
        Ok(name) => name,
        Err(response) => return response.into_response(),
    };
    let model = match normalize_anthropic_upstream_test_request(request) {
        Ok(model) => model,
        Err(response) => return response.into_response(),
    };
    let target = match state
        .admin_anthropic_upstream_store
        .load_admin_anthropic_upstream_probe_target(&name)
        .await
    {
        Ok(Some(target)) => target,
        Ok(None) => return not_found("Anthropic upstream channel not found").into_response(),
        Err(err) => {
            tracing::warn!(
                channel = %name,
                error = %err,
                "failed to load Anthropic upstream probe target"
            );
            return internal_error("Failed to load Anthropic upstream channel").into_response();
        },
    };
    if let Err(response) = enforce_anthropic_upstream_test_cooldown(target.last_test_at, now_ms()) {
        return response.into_response();
    }
    let rpm_limiter = state.provider_state.rpm_limiter();
    let output =
        anthropic_upstream_probe::test_messages_model(&target, &model, rpm_limiter.as_ref()).await;
    let usage_event =
        anthropic_upstream_probe::usage_event_for_messages_test(&name, &model, &output);
    let usage_event_id = usage_event.event_id.clone();
    append_admin_anthropic_probe_usage_event(&state, usage_event).await;
    let update = core_store::AdminAnthropicUpstreamTestStatusUpdate {
        model: model.clone(),
        status: output.status.clone(),
        latency_ms: Some(output.latency_ms),
        checked_at_ms: output.checked_at_ms,
        error: output.error.clone(),
    };
    match state
        .admin_anthropic_upstream_store
        .save_admin_anthropic_upstream_test_status(&name, update)
        .await
    {
        Ok(Some(channel)) => Json(AdminAnthropicUpstreamProbeResponse {
            ok: output.status == "ok" && output.error.is_none(),
            status: output.status,
            status_code: output.status_code,
            latency_ms: output.latency_ms,
            error: output.error,
            channel,
            generated_at: now_ms(),
        })
        .into_response(),
        Ok(None) => {
            tracing::warn!(
                channel = %name,
                model = %model,
                event_id = %usage_event_id,
                "admin Anthropic upstream model test completed but channel was deleted before status save"
            );
            not_found("Anthropic upstream channel not found").into_response()
        },
        Err(err) => {
            tracing::warn!(
                channel = %name,
                error = %err,
                "failed to save Anthropic upstream test status"
            );
            internal_error("Failed to save Anthropic upstream test status").into_response()
        },
    }
}

pub(crate) fn kiro_cache_simulation_config_from_admin_config(
    config: &AdminRuntimeConfig,
) -> KiroCacheSimulationConfig {
    KiroCacheSimulationConfig {
        mode: KiroCacheSimulationMode::from_runtime_value(&config.kiro_prefix_cache_mode),
        prefix_cache_max_tokens: config.kiro_prefix_cache_max_tokens,
        prefix_cache_entry_ttl: Duration::from_secs(config.kiro_prefix_cache_entry_ttl_seconds),
        conversation_anchor_max_entries: usize::try_from(
            config.kiro_conversation_anchor_max_entries,
        )
        .unwrap_or(usize::MAX),
        conversation_anchor_ttl: Duration::from_secs(config.kiro_conversation_anchor_ttl_seconds),
    }
}

pub(crate) async fn import_admin_kiro_account(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Json(request): Json<ImportLocalKiroAccountRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    if let Err(response) = validate_kiro_channel_limit_inputs(
        request.kiro_channel_max_concurrency,
        request.kiro_channel_rpm_limit,
        request.kiro_channel_min_start_interval_ms,
    ) {
        return response.into_response();
    }
    let sqlite_path = request
        .sqlite_path
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(local_import::default_sqlite_path);
    let mut auth =
        match local_import::import_from_sqlite(&sqlite_path, request.name.as_deref()).await {
            Ok(auth) => auth,
            Err(_) => return internal_error("Failed to import local Kiro auth").into_response(),
        };
    if let Some(value) = request.kiro_channel_max_concurrency {
        auth.kiro_channel_max_concurrency = Some(value);
    }
    if let Some(value) = request.kiro_channel_rpm_limit {
        auth.kiro_channel_rpm_limit = Some(value);
    }
    if let Some(value) = request.kiro_channel_min_start_interval_ms {
        auth.kiro_channel_min_start_interval_ms = Some(value);
    }
    create_or_replace_kiro_account(state, auth.canonicalize()).await
}

pub(crate) async fn import_admin_kiro_auth_account(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Json(request): Json<ImportParsedKiroAccountRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let auth = match kiro_auth_from_import_request(request) {
        Ok(auth) => auth,
        Err(response) => return response.into_response(),
    };
    create_or_replace_kiro_account(state, auth).await
}

pub(crate) async fn create_admin_kiro_manual_account(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Json(request): Json<CreateManualKiroAccountRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let auth = match kiro_auth_from_manual_request(request) {
        Ok(auth) => auth,
        Err(response) => return response.into_response(),
    };
    create_or_replace_kiro_account(state, auth).await
}

pub(crate) async fn patch_admin_kiro_account(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Json(request): Json<PatchKiroAccountRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let name = match normalize_account_name(&name) {
        Ok(name) => name,
        Err(response) => return response.into_response(),
    };
    let patch = match normalize_kiro_account_patch(request) {
        Ok(patch) => patch,
        Err(response) => return response.into_response(),
    };
    let sync_status_cache = patch.status.is_some();
    if let Some(Some(proxy_id)) = patch.proxy_config_id.as_ref() {
        let proxy = match state
            .admin_proxy_store
            .get_admin_proxy_config(proxy_id)
            .await
        {
            Ok(Some(proxy)) => proxy,
            Ok(None) => return not_found("LLM gateway proxy config not found").into_response(),
            Err(_) => {
                return internal_error("Failed to load llm gateway proxy config").into_response();
            },
        };
        if proxy.status != KEY_STATUS_ACTIVE {
            return bad_request("proxy config must be active before account binding")
                .into_response();
        }
    }
    match state
        .admin_kiro_account_store
        .patch_admin_kiro_account(&name, patch)
        .await
    {
        Ok(Some(account)) => {
            if sync_status_cache {
                sync_kiro_status_after_account_update(&state, &account).await;
            }
            Json(account).into_response()
        },
        Ok(None) => not_found("Kiro account not found").into_response(),
        Err(_) => internal_error("Failed to update Kiro account").into_response(),
    }
}

pub(crate) async fn delete_admin_kiro_account(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let name = match normalize_account_name(&name) {
        Ok(name) => name,
        Err(response) => return response.into_response(),
    };
    match state
        .admin_kiro_account_store
        .delete_admin_kiro_account(&name)
        .await
    {
        Ok(Some(_account)) => Json(serde_json::json!({"status": "ok"})).into_response(),
        Ok(None) => not_found("Kiro account not found").into_response(),
        Err(_) => internal_error("Failed to delete Kiro account").into_response(),
    }
}

pub(crate) async fn get_admin_kiro_account_balance(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match state
        .admin_kiro_account_store
        .get_admin_kiro_balance(&name)
        .await
    {
        Ok(Some(balance)) => Json(balance).into_response(),
        Ok(None) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ErrorResponse {
                error: "Kiro balance cache is not ready yet".to_string(),
                code: StatusCode::SERVICE_UNAVAILABLE.as_u16(),
            }),
        )
            .into_response(),
        Err(_) => internal_error("Failed to load Kiro account balance").into_response(),
    }
}

pub(crate) async fn refresh_admin_kiro_account_balance(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let route = match state
        .admin_kiro_account_store
        .resolve_admin_kiro_account_route(&name)
        .await
    {
        Ok(Some(route)) => route,
        Ok(None) => return not_found("Kiro account not found").into_response(),
        Err(_) => return internal_error("Failed to load Kiro account").into_response(),
    };
    let now = now_ms();
    let route_store = state.provider_state.route_store();
    match kiro_refresh::fetch_usage_limits_for_route(&route, route_store.as_ref(), true).await {
        Ok(usage) => {
            let balance = admin_kiro_balance_from_usage(&usage)
                .with_manual_usage_limit(route.manual_usage_limit);
            let cache = core_store::AdminKiroCacheView {
                status: "ready".to_string(),
                last_checked_at: Some(now),
                last_success_at: Some(now),
                error_message: None,
                ..core_store::AdminKiroCacheView::default()
            };
            if let Err(err) = state
                .admin_kiro_account_store
                .save_admin_kiro_status_cache(core_store::AdminKiroStatusCacheUpdate {
                    account_name: name.clone(),
                    balance: Some(balance.clone()),
                    refreshed_at_ms: now,
                    expires_at_ms: now
                        + (cache.refresh_interval_seconds.min(i64::MAX as u64 / 1000) as i64
                            * 1000),
                    cache,
                    last_error: None,
                })
                .await
            {
                tracing::warn!(account_name = %name, "failed to persist kiro balance cache: {err:#}");
                if route.manual_usage_limit.is_some() {
                    return internal_error("Failed to reconcile Kiro credit balance")
                        .into_response();
                }
            }
            if route.manual_usage_limit.is_some() {
                match state
                    .admin_kiro_account_store
                    .get_admin_kiro_balance(&name)
                    .await
                {
                    Ok(Some(persisted)) => Json(persisted).into_response(),
                    _ => internal_error("Failed to load reconciled Kiro credit balance")
                        .into_response(),
                }
            } else {
                Json(balance).into_response()
            }
        },
        Err(err) => {
            let cache = core_store::AdminKiroCacheView {
                status: "error".to_string(),
                last_checked_at: Some(now),
                error_message: Some(err.to_string()),
                ..core_store::AdminKiroCacheView::default()
            };
            let _ = state
                .admin_kiro_account_store
                .save_admin_kiro_status_cache(core_store::AdminKiroStatusCacheUpdate {
                    account_name: name,
                    balance: None,
                    refreshed_at_ms: now,
                    expires_at_ms: now + 60_000,
                    cache,
                    last_error: Some(err.to_string()),
                })
                .await;
            (
                StatusCode::BAD_GATEWAY,
                Json(ErrorResponse {
                    error: format!("Failed to refresh Kiro account balance: {err}"),
                    code: StatusCode::BAD_GATEWAY.as_u16(),
                }),
            )
                .into_response()
        },
    }
}

pub(crate) async fn probe_admin_kiro_account_model(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Json(request): Json<ProbeKiroAccountModelRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let name = match normalize_account_name(&name) {
        Ok(name) => name,
        Err(response) => return response.into_response(),
    };
    let request = match normalize_probe_kiro_account_model_request(request) {
        Ok(request) => request,
        Err(response) => return response.into_response(),
    };
    let mut route = match state
        .admin_kiro_account_store
        .resolve_admin_kiro_account_route(&name)
        .await
    {
        Ok(Some(route)) => route,
        Ok(None) => return not_found("Kiro account not found").into_response(),
        Err(_) => return internal_error("Failed to load Kiro account").into_response(),
    };
    let (proxy, proxy_source) = match resolve_admin_kiro_probe_proxy(&state, &route, &request).await
    {
        Ok(value) => value,
        Err(response) => return response.into_response(),
    };
    route.proxy = proxy.clone();
    let Some(_lease) = state.provider_state.kiro_probe_lease(&route) else {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(ErrorResponse {
                error: "Kiro account busy or cooling down".into(),
                code: 429,
            }),
        )
            .into_response();
    };
    let upstream_request = build_direct_kiro_model_probe_request(&request.model);
    let upstream_url = format!(
        "{}/generateAssistantResponse",
        kiro_refresh::runtime_upstream_base_url(&route.api_region)
    );
    let started_at = Instant::now();
    let rpm_limiter = state.provider_state.rpm_limiter();
    match provider::call_kiro_generate_for_route(
        &route,
        state.provider_state.route_store().as_ref(),
        rpm_limiter.as_ref(),
        upstream_url,
        upstream_request,
    )
    .await
    {
        Ok((protocol, response)) => {
            let upstream_status_code = response.status().as_u16();
            let verified = match tokio::time::timeout(
                std::time::Duration::from_secs(30),
                anthropic_upstream_probe::read_limited_response_body(response),
            )
            .await
            {
                Ok(Ok(bytes)) => verify_kiro_probe(protocol, &bytes, &request.model),
                Ok(Err(error)) => Err(error),
                Err(_) => Err("Kiro model probe response timed out".into()),
            };
            let (status, model_confirmed, message) = match verified {
                Ok(true) => (StatusCode::OK, true, "Kiro model probe succeeded".to_owned()),
                Ok(false) => (
                    StatusCode::OK,
                    false,
                    "Kiro returned text but did not report a model ID".to_owned(),
                ),
                Err(error) => (StatusCode::BAD_GATEWAY, false, error),
            };
            (status, Json(AdminKiroModelProbeResponse {
                ok: status.is_success(),
                model_confirmed,
                account_name: name,
                model: request.model,
                api_region: route.api_region,
                proxy_source: proxy_source.as_str().to_string(),
                proxy_url: proxy.map(|value| value.proxy_url),
                upstream_status_code,
                latency_ms: started_at.elapsed().as_millis().min(i64::MAX as u128) as i64,
                checked_at: now_ms(),
                message,
            }))
            .into_response()
        },
        Err(err) => (
            err.status(),
            Json(AdminKiroModelProbeResponse {
                ok: false,
                model_confirmed: false,
                account_name: name,
                model: request.model,
                api_region: route.api_region,
                proxy_source: proxy_source.as_str().to_string(),
                proxy_url: proxy.map(|value| value.proxy_url),
                upstream_status_code: err.status().as_u16(),
                latency_ms: started_at.elapsed().as_millis().min(i64::MAX as u128) as i64,
                checked_at: now_ms(),
                message: summarize_upstream_error_body(&err.body_text()),
            }),
        )
            .into_response(),
    }
}


pub(crate) fn validate_kiro_thinking_guard_keywords(
    keywords: &BTreeMap<String, Vec<String>>,
) -> Result<(), AdminHttpError> {
    const CATEGORIES: [&str; 3] =
        ["identity_probe", "kiro_environment_probe", "prompt_exfiltration"];
    if keywords
        .keys()
        .any(|category| !CATEGORIES.contains(&category.as_str()))
    {
        return Err(bad_request("kiro_thinking_guard_keywords contains an unsupported category"));
    }
    let phrase_count = keywords.values().map(Vec::len).sum::<usize>();
    if phrase_count == 0 || phrase_count > 512 {
        return Err(bad_request(
            "kiro_thinking_guard_keywords must contain between 1 and 512 phrases",
        ));
    }
    if keywords.values().flatten().any(|phrase| {
        let length = phrase.trim().chars().count();
        !(2..=128).contains(&length)
    }) {
        return Err(bad_request(
            "kiro_thinking_guard_keywords phrases must contain between 2 and 128 characters",
        ));
    }
    Ok(())
}

pub(crate) fn normalize_guard_template(
    field: &str,
    value: String,
    identity: bool,
) -> Result<String, AdminHttpError> {
    let value = value.trim().to_string();
    if value.is_empty() || value.chars().count() > 2_000 {
        return Err(bad_request(&format!("{field} must contain between 1 and 2000 characters")));
    }
    if identity && (!value.contains("{model_name}") || !value.contains("{model_id}")) {
        return Err(bad_request(&format!("{field} must contain {{model_name}} and {{model_id}}")));
    }
    Ok(value)
}

pub(crate) fn validate_runtime_refresh_window(
    min_seconds: u64,
    max_seconds: u64,
) -> Result<(), AdminHttpError> {
    if !(MIN_RUNTIME_STATUS_REFRESH_INTERVAL_SECONDS..=MAX_RUNTIME_STATUS_REFRESH_INTERVAL_SECONDS)
        .contains(&min_seconds)
        || !(MIN_RUNTIME_STATUS_REFRESH_INTERVAL_SECONDS
            ..=MAX_RUNTIME_STATUS_REFRESH_INTERVAL_SECONDS)
            .contains(&max_seconds)
    {
        return Err(bad_request("refresh window seconds must be between 30 and 3600"));
    }
    if min_seconds > max_seconds {
        return Err(bad_request("refresh min interval must be less than or equal to max interval"));
    }
    Ok(())
}

pub(crate) fn validate_kiro_prefix_cache_mode(mode: &str) -> Result<(), AdminHttpError> {
    if matches!(mode, KIRO_PREFIX_CACHE_MODE_FORMULA | core_store::DEFAULT_KIRO_PREFIX_CACHE_MODE) {
        Ok(())
    } else {
        Err(bad_request("kiro_prefix_cache_mode is invalid"))
    }
}

pub(crate) async fn resolve_key_effective_kiro_cache_policy(
    state: &HttpState,
    key: core_store::AdminKey,
) -> anyhow::Result<core_store::AdminKey> {
    let config = state.admin_config_store.get_admin_runtime_config().await?;
    let keys = apply_effective_kiro_cache_policies(vec![key], &config)?;
    let keys = attach_kiro_candidate_credit_summaries(state, keys).await?;
    Ok(keys.into_iter().next().expect("single key should remain"))
}

pub(crate) fn apply_effective_kiro_cache_policies(
    mut keys: Vec<core_store::AdminKey>,
    config: &AdminRuntimeConfig,
) -> anyhow::Result<Vec<core_store::AdminKey>> {
    let runtime_policy = parse_kiro_cache_policy_json(&config.kiro_cache_policy_json)?;
    for key in keys
        .iter_mut()
        .filter(|key| key.provider_type == PROVIDER_KIRO)
    {
        let effective = resolve_effective_kiro_cache_policy(
            &runtime_policy,
            key.kiro_cache_policy_override_json.as_deref(),
        )?;
        key.effective_kiro_cache_policy_json = serde_json::to_string(&effective)?;
        key.uses_global_kiro_cache_policy =
            uses_global_kiro_cache_policy(key.kiro_cache_policy_override_json.as_deref());
    }
    Ok(keys)
}

pub(crate) async fn attach_kiro_candidate_credit_summaries(
    state: &HttpState,
    keys: Vec<core_store::AdminKey>,
) -> anyhow::Result<Vec<core_store::AdminKey>> {
    if !keys.iter().any(|key| key.provider_type == PROVIDER_KIRO) {
        return Ok(keys);
    }
    if keys
        .iter()
        .filter(|key| key.provider_type == PROVIDER_KIRO)
        .all(|key| key.kiro_candidate_credit_summary.is_some())
    {
        return Ok(keys);
    }
    let accounts = state
        .admin_kiro_account_store
        .list_admin_kiro_accounts()
        .await?;
    let groups = state
        .admin_account_group_store
        .list_admin_account_groups(PROVIDER_KIRO)
        .await?;
    Ok(apply_kiro_candidate_credit_summaries(keys, &accounts, &groups))
}

pub(crate) fn apply_kiro_candidate_credit_summaries(
    mut keys: Vec<core_store::AdminKey>,
    accounts: &[core_store::AdminKiroAccount],
    groups: &[core_store::AdminAccountGroup],
) -> Vec<core_store::AdminKey> {
    let all_account_names = accounts
        .iter()
        .map(|account| account.name.clone())
        .collect::<Vec<_>>();
    let accounts_by_name = accounts
        .iter()
        .map(|account| (account.name.as_str(), account))
        .collect::<BTreeMap<_, _>>();
    let groups_by_id = groups
        .iter()
        .map(|group| (group.id.as_str(), group))
        .collect::<BTreeMap<_, _>>();
    for key in keys
        .iter_mut()
        .filter(|key| key.provider_type == PROVIDER_KIRO)
    {
        key.kiro_candidate_credit_summary = Some(build_kiro_candidate_credit_summary(
            key,
            &accounts_by_name,
            &groups_by_id,
            &all_account_names,
        ));
    }
    keys
}

pub(crate) fn build_kiro_candidate_credit_summary(
    key: &core_store::AdminKey,
    accounts_by_name: &BTreeMap<&str, &core_store::AdminKiroAccount>,
    groups_by_id: &BTreeMap<&str, &core_store::AdminAccountGroup>,
    all_account_names: &[String],
) -> core_store::AdminKiroKeyCandidateCreditSummary {
    let mut seen = HashSet::<String>::new();
    let mut summary = core_store::AdminKiroKeyCandidateCreditSummary::default();
    let preferred_pool_strategy =
        core_store::normalize_kiro_pool_strategy(&key.preferred_pool_strategy)
            .unwrap_or(core_store::KIRO_POOL_STRATEGY_BALANCED);
    for account_name in select_kiro_candidate_account_names(key, groups_by_id, all_account_names) {
        if !seen.insert(account_name.clone()) {
            continue;
        }
        let Some(account) = accounts_by_name.get(account_name.as_str()) else {
            continue;
        };
        summary.candidate_count += 1;
        if account.disabled {
            summary.disabled_candidate_count += 1;
        } else {
            summary.enabled_candidate_count += 1;
        }
        let account_pool_strategy =
            core_store::normalize_kiro_pool_strategy(&account.pool_strategy)
                .unwrap_or(core_store::KIRO_POOL_STRATEGY_BALANCED);
        if account_pool_strategy == preferred_pool_strategy {
            summary.preferred_pool_candidate_count += 1;
        }
        if let Some(balance) = account.balance.as_ref() {
            summary.loaded_balance_count += 1;
            summary.total_limit += balance.usage_limit.max(0.0);
            summary.total_remaining += balance.remaining.max(0.0);
        } else {
            summary.missing_balance_count += 1;
        }
    }
    summary
}

pub(crate) fn select_kiro_candidate_account_names(
    key: &core_store::AdminKey,
    groups_by_id: &BTreeMap<&str, &core_store::AdminAccountGroup>,
    all_account_names: &[String],
) -> Vec<String> {
    let route_strategy = key.route_strategy.as_deref().unwrap_or("auto");
    let group_account_names = key
        .account_group_id
        .as_deref()
        .and_then(|group_id| groups_by_id.get(group_id))
        .map(|group| group.account_names.clone());
    match route_strategy {
        "fixed" => {
            if let Some(group_account_names) = group_account_names {
                group_account_names
            } else {
                key.fixed_account_name
                    .as_ref()
                    .filter(|value| !value.trim().is_empty())
                    .map(|value| vec![value.clone()])
                    .unwrap_or_default()
            }
        },
        "auto" => {
            if let Some(group_account_names) = group_account_names {
                group_account_names
            } else if let Some(auto_account_names) = key
                .auto_account_names
                .as_ref()
                .filter(|names| !names.is_empty())
            {
                auto_account_names.clone()
            } else {
                all_account_names.to_vec()
            }
        },
        _ => Vec::new(),
    }
}

pub(crate) async fn validate_kiro_model_group_preferences(
    state: &HttpState,
    patch: &AdminKeyPatch,
) -> Result<(), AdminHttpError> {
    let Some(preferences) = patch.kiro_model_group_preferences.as_ref() else {
        return Ok(());
    };
    if preferences.is_empty() {
        return Ok(());
    }
    let groups = state
        .admin_account_group_store
        .list_admin_account_groups(PROVIDER_KIRO)
        .await
        .map_err(|_| internal_error("Failed to load Kiro account groups"))?;
    let group_ids = groups
        .iter()
        .map(|group| group.id.as_str())
        .collect::<HashSet<_>>();

    // model -> group id -> Kiro account group
    // Rejecting bad links here keeps request routing deterministic.
    for (model, group_id) in preferences {
        if !group_ids.contains(group_id.as_str()) {
            return Err(bad_request(&format!(
                "kiro_model_group_preferences references unknown Kiro account group `{group_id}` \
                 for model `{model}`"
            )));
        }
    }
    Ok(())
}

pub(crate) async fn validate_kiro_model_channel_preferences(
    state: &HttpState,
    patch: &AdminKeyPatch,
) -> Result<(), AdminHttpError> {
    let Some(preferences) = patch.kiro_model_channel_preferences.as_ref() else {
        return Ok(());
    };
    if preferences.is_empty() {
        return Ok(());
    }
    let channels = state
        .admin_anthropic_upstream_store
        .list_admin_anthropic_upstream_channels()
        .await
        .map_err(|_| internal_error("Failed to load Anthropic upstream channels"))?;
    validate_model_channel_preferences_against_channels(preferences, &channels)
}

pub(crate) fn validate_model_channel_preferences_against_channels(
    preferences: &BTreeMap<String, String>,
    channels: &[core_store::AdminAnthropicUpstreamChannel],
) -> Result<(), AdminHttpError> {
    let channel_names = channels
        .iter()
        .map(|channel| channel.name.as_str())
        .collect::<HashSet<_>>();

    for (model, channel_name) in preferences {
        if !channel_names.contains(channel_name.as_str()) {
            return Err(bad_request(&format!(
                "kiro_model_channel_preferences references unknown Anthropic upstream channel \
                 `{channel_name}` for model `{model}`"
            )));
        }
    }
    Ok(())
}


pub(crate) fn normalize_kiro_key_patch(
    mut request: PatchLlmGatewayKeyRequest,
) -> Result<AdminKeyPatch, AdminHttpError> {
    request.public_visible = None;
    request.request_max_concurrency = None;
    request.request_min_start_interval_ms = None;
    request.request_max_concurrency_unlimited = false;
    request.request_min_start_interval_ms_unlimited = false;
    request.full_request_logging_enabled = None;
    normalize_key_patch(request)
}


pub(crate) fn normalize_kiro_policy_fallback_model(raw: &str) -> Result<String, AdminHttpError> {
    let model = raw.trim();
    if model.is_empty() || model.len() > 128 {
        return Err(bad_request("kiro_policy_fallback_model must contain 1 to 128 bytes"));
    }
    Ok(model.to_string())
}


pub(crate) fn normalize_anthropic_upstream_base_url(raw: &str) -> Result<String, AdminHttpError> {
    let trimmed = raw.trim().trim_end_matches('/');
    let parsed =
        url::Url::parse(trimmed).map_err(|_| bad_request("base_url must be a valid URL"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(bad_request("base_url must be an http or https URL"));
    }
    let Some(host) = parsed.host_str() else {
        return Err(bad_request("base_url must include a host"));
    };
    let normalized_host = host.trim_end_matches('.').to_ascii_lowercase();
    if normalized_host == "localhost"
        || normalized_host.ends_with(".localhost")
        || normalized_host == "metadata.google.internal"
    {
        return Err(bad_request("base_url host is not allowed"));
    }
    let ip_host = normalized_host
        .strip_prefix('[')
        .and_then(|value| value.strip_suffix(']'))
        .unwrap_or(&normalized_host);
    if let Ok(ip) = ip_host.parse::<IpAddr>() {
        if is_private_or_loopback_ip(ip) {
            return Err(bad_request("base_url host is not allowed"));
        }
    }
    Ok(trimmed.to_string())
}

pub(crate) fn normalize_anthropic_upstream_proxy_mode(
    raw: Option<&str>,
) -> Result<String, AdminHttpError> {
    let mode = raw
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("inherit");
    match mode {
        "inherit" | "direct" | "fixed" => Ok(mode.to_string()),
        _ => Err(bad_request("proxy_mode must be `inherit`, `direct`, or `fixed`")),
    }
}

pub(crate) fn normalize_new_anthropic_upstream_channel(
    request: CreateAdminAnthropicUpstreamChannelRequest,
) -> Result<core_store::NewAdminAnthropicUpstreamChannel, AdminHttpError> {
    let name = normalize_name(&request.name)?;
    let status = match request.status.as_deref() {
        Some(raw) => normalize_status(raw)?,
        None => KEY_STATUS_ACTIVE.to_string(),
    };
    let base_url = normalize_anthropic_upstream_base_url(&request.base_url)?;
    let api_key = request.api_key.trim().to_string();
    if api_key.is_empty() {
        return Err(bad_request("api_key is required"));
    }
    let weight = request
        .weight
        .unwrap_or(core_store::DEFAULT_ANTHROPIC_UPSTREAM_WEIGHT);
    validate_range("weight", weight, 1, MAX_ANTHROPIC_UPSTREAM_WEIGHT)?;
    let max_concurrency = request
        .max_concurrency
        .unwrap_or(core_store::DEFAULT_ANTHROPIC_UPSTREAM_MAX_CONCURRENCY);
    validate_range("max_concurrency", max_concurrency, 1, MAX_KEY_REQUEST_MAX_CONCURRENCY)?;
    let rpm_limit = request
        .rpm_limit
        .unwrap_or(core_store::DEFAULT_ANTHROPIC_UPSTREAM_RPM_LIMIT);
    validate_rpm_limit("rpm_limit", rpm_limit)?;
    let min_start_interval_ms = request
        .min_start_interval_ms
        .unwrap_or(core_store::DEFAULT_ANTHROPIC_UPSTREAM_MIN_START_INTERVAL_MS);
    validate_max(
        "min_start_interval_ms",
        min_start_interval_ms,
        MAX_KEY_REQUEST_MIN_START_INTERVAL_MS,
    )?;
    core_store::validate_anthropic_cache_hit_rate_limits(&request.cache_hit_rate_limits)
        .map_err(|err| bad_request(&err.to_string()))?;
    let proxy_mode = normalize_anthropic_upstream_proxy_mode(request.proxy_mode.as_deref())?;
    let proxy_config_id = request
        .proxy_config_id
        .as_deref()
        .and_then(normalize_optional_string);
    if proxy_mode == "fixed" && proxy_config_id.is_none() {
        return Err(bad_request("proxy_config_id is required when proxy_mode is `fixed`"));
    }
    Ok(core_store::NewAdminAnthropicUpstreamChannel {
        name,
        status,
        base_url,
        api_key,
        weight,
        max_concurrency,
        rpm_limit,
        min_start_interval_ms,
        cache_hit_rate_limits: request.cache_hit_rate_limits,
        proxy_mode,
        proxy_config_id,
        created_at_ms: now_ms(),
    })
}

pub(crate) fn normalize_anthropic_upstream_channel_patch(
    request: PatchAdminAnthropicUpstreamChannelRequest,
) -> Result<core_store::AdminAnthropicUpstreamChannelPatch, AdminHttpError> {
    let status = match request.status.as_deref() {
        Some(raw) => Some(normalize_status(raw)?),
        None => None,
    };
    let base_url = request
        .base_url
        .as_deref()
        .map(normalize_anthropic_upstream_base_url)
        .transpose()?;
    let api_key = match request.api_key {
        Some(raw) => {
            let trimmed = raw.trim().to_string();
            if trimmed.is_empty() {
                return Err(bad_request("api_key must not be empty"));
            }
            Some(trimmed)
        },
        None => None,
    };
    if let Some(weight) = request.weight {
        validate_range("weight", weight, 1, MAX_ANTHROPIC_UPSTREAM_WEIGHT)?;
    }
    if let Some(max_concurrency) = request.max_concurrency {
        validate_range(
            "max_concurrency",
            max_concurrency,
            1,
            MAX_KEY_REQUEST_MAX_CONCURRENCY,
        )?;
    }
    if let Some(rpm_limit) = request.rpm_limit {
        validate_rpm_limit("rpm_limit", rpm_limit)?;
    }
    if let Some(min_start_interval_ms) = request.min_start_interval_ms {
        validate_max(
            "min_start_interval_ms",
            min_start_interval_ms,
            MAX_KEY_REQUEST_MIN_START_INTERVAL_MS,
        )?;
    }
    if let Some(limits) = request.cache_hit_rate_limits.as_deref() {
        core_store::validate_anthropic_cache_hit_rate_limits(limits)
            .map_err(|err| bad_request(&err.to_string()))?;
    }
    let proxy_mode = request
        .proxy_mode
        .as_deref()
        .map(|raw| normalize_anthropic_upstream_proxy_mode(Some(raw)))
        .transpose()?;
    let proxy_config_id = request
        .proxy_config_id
        .map(|value| value.as_deref().and_then(normalize_optional_string));
    if proxy_mode.as_deref() == Some("fixed")
        && !proxy_config_id
            .as_ref()
            .is_some_and(|value| value.is_some())
    {
        return Err(bad_request("proxy_config_id is required when proxy_mode is `fixed`"));
    }
    Ok(core_store::AdminAnthropicUpstreamChannelPatch {
        status,
        base_url,
        api_key,
        weight: request.weight,
        max_concurrency: request.max_concurrency,
        rpm_limit: request.rpm_limit,
        min_start_interval_ms: request.min_start_interval_ms,
        cache_hit_rate_limits: request.cache_hit_rate_limits,
        proxy_mode,
        proxy_config_id,
        clear_last_error: request.clear_last_error,
        updated_at_ms: now_ms(),
    })
}

pub(crate) fn normalize_anthropic_upstream_test_request(
    request: TestAdminAnthropicUpstreamChannelRequest,
) -> Result<String, AdminHttpError> {
    let model = request.model.trim().to_string();
    if model.is_empty() {
        return Err(bad_request("model is required"));
    }
    Ok(model)
}

pub(crate) fn enforce_anthropic_upstream_test_cooldown(
    last_test_at_ms: Option<i64>,
    now_ms: i64,
) -> Result<(), AdminHttpError> {
    let Some(last_test_at_ms) = last_test_at_ms else {
        return Ok(());
    };
    let remaining_ms = last_test_at_ms
        .saturating_add(ADMIN_ANTHROPIC_UPSTREAM_TEST_COOLDOWN_MS)
        .saturating_sub(now_ms);
    if remaining_ms <= 0 {
        return Ok(());
    }
    let retry_after_seconds = ((remaining_ms as u64).saturating_add(999)) / 1_000;
    Err(too_many_requests(&format!(
        "Anthropic upstream model test is cooling down; retry after {retry_after_seconds}s"
    )))
}


pub(crate) fn normalize_kiro_pool_strategy_input(raw: &str) -> Result<String, AdminHttpError> {
    core_store::normalize_kiro_pool_strategy(raw)
        .map(str::to_string)
        .ok_or_else(|| bad_request("pool strategy must be `balanced` or `credit_first`"))
}

pub(crate) fn normalize_anthropic_upstream_pool_mode_input(
    raw: &str,
) -> Result<String, AdminHttpError> {
    core_store::normalize_anthropic_upstream_pool_mode(raw)
        .map(str::to_string)
        .ok_or_else(|| {
            bad_request(
                "kiro_anthropic_upstream_pool_mode must be `disabled`, `preferred_before_kiro`, \
                 `kiro_before_anthropic`, or `only`",
            )
        })
}


pub(crate) enum KiroAuthSourceConfig {
    Manual,
    Imported { source: &'static str, source_db_path: Option<String>, last_imported_at: Option<i64> },
}

pub(crate) fn kiro_auth_from_manual_request(
    request: CreateManualKiroAccountRequest,
) -> Result<KiroAuthRecord, AdminHttpError> {
    kiro_auth_from_request_fields(request.auth, KiroAuthSourceConfig::Manual)
}

pub(crate) fn kiro_auth_from_import_request(
    request: ImportParsedKiroAccountRequest,
) -> Result<KiroAuthRecord, AdminHttpError> {
    let last_imported_at = match request.last_imported_at {
        Some(value) if value < 0 => return Err(bad_request("last_imported_at must be >= 0")),
        Some(value) => Some(value),
        None => Some(now_ms()),
    };
    kiro_auth_from_request_fields(request.auth, KiroAuthSourceConfig::Imported {
        source: "kiro-cli",
        source_db_path: normalize_optional_string_option(request.source_db_path.as_deref()),
        last_imported_at,
    })
}

pub(crate) fn kiro_auth_from_request_fields(
    request: KiroAuthRequestFields,
    source_config: KiroAuthSourceConfig,
) -> Result<KiroAuthRecord, AdminHttpError> {
    let KiroAuthRequestFields {
        name,
        access_token,
        refresh_token,
        profile_arn,
        expires_at,
        auth_method,
        client_id,
        client_secret,
        region,
        auth_region,
        api_region,
        machine_id,
        provider,
        email,
        subscription_title,
        kiro_channel_max_concurrency,
        kiro_channel_rpm_limit,
        kiro_channel_min_start_interval_ms,
        minimum_remaining_credits_before_block,
        manual_usage_limit,
        pool_strategy,
        disabled,
    } = request;
    let name = normalize_account_name(&name)?;
    validate_kiro_channel_limit_inputs(
        kiro_channel_max_concurrency,
        kiro_channel_rpm_limit,
        kiro_channel_min_start_interval_ms,
    )?;
    if let Some(value) = minimum_remaining_credits_before_block {
        if !value.is_finite() || value < 0.0 {
            return Err(bad_request("minimum_remaining_credits_before_block must be >= 0"));
        }
    }
    if let Some(Some(value)) = manual_usage_limit {
        if !value.is_finite() || value < 0.0 {
            return Err(bad_request("manual_usage_limit must be >= 0"));
        }
    }
    let pool_strategy = pool_strategy
        .as_deref()
        .map(normalize_kiro_pool_strategy_input)
        .transpose()?;
    let (source, source_db_path, last_imported_at) = match source_config {
        KiroAuthSourceConfig::Manual => (Some("manual".to_string()), None, Some(now_ms())),
        KiroAuthSourceConfig::Imported {
            source,
            source_db_path,
            last_imported_at,
        } => (Some(source.to_string()), source_db_path, last_imported_at),
    };
    Ok(KiroAuthRecord {
        name,
        access_token: normalize_optional_string_option(access_token.as_deref()),
        refresh_token: normalize_optional_string_option(refresh_token.as_deref()),
        profile_arn: normalize_optional_string_option(profile_arn.as_deref()),
        expires_at: normalize_optional_string_option(expires_at.as_deref()),
        auth_method: normalize_optional_string_option(auth_method.as_deref()),
        client_id: normalize_optional_string_option(client_id.as_deref()),
        client_secret: normalize_optional_string_option(client_secret.as_deref()),
        region: normalize_optional_string_option(region.as_deref()),
        auth_region: normalize_optional_string_option(auth_region.as_deref()),
        api_region: normalize_optional_string_option(api_region.as_deref()),
        machine_id: normalize_optional_string_option(machine_id.as_deref()),
        provider: normalize_optional_string_option(provider.as_deref()),
        email: normalize_optional_string_option(email.as_deref()),
        subscription_title: normalize_optional_string_option(subscription_title.as_deref()),
        kiro_channel_max_concurrency,
        kiro_channel_rpm_limit,
        kiro_channel_min_start_interval_ms,
        minimum_remaining_credits_before_block,
        manual_usage_limit: manual_usage_limit.flatten(),
        pool_strategy,
        disabled,
        disabled_reason: None,
        source,
        source_db_path,
        last_imported_at,
        ..KiroAuthRecord::default()
    }
    .canonicalize())
}

pub(crate) fn new_admin_kiro_account_from_auth(
    auth: KiroAuthRecord,
    created_at_ms: i64,
) -> Result<NewAdminKiroAccount, AdminHttpError> {
    let name = auth.name.clone();
    let auth_method = auth.auth_method().to_string();
    let profile_arn = auth.profile_arn.clone();
    let max_concurrency = auth.effective_kiro_channel_max_concurrency();
    let rpm_limit = auth.effective_kiro_channel_rpm_limit();
    let min_start_interval_ms = auth.effective_kiro_channel_min_start_interval_ms();
    let proxy_config_id = auth.proxy_selection().proxy_config_id;
    let status = if auth.disabled { KEY_STATUS_DISABLED } else { KEY_STATUS_ACTIVE }.to_string();
    let auth_json = serde_json::to_string(&auth)
        .map_err(|_| internal_error("Failed to encode Kiro account auth"))?;
    Ok(NewAdminKiroAccount {
        name,
        auth_method,
        account_id: None,
        profile_arn,
        user_id: None,
        status,
        auth_json,
        max_concurrency: Some(max_concurrency),
        rpm_limit: Some(rpm_limit),
        min_start_interval_ms: Some(min_start_interval_ms),
        proxy_config_id,
        created_at_ms,
    })
}

pub(crate) async fn create_or_replace_kiro_account(
    state: HttpState,
    auth: KiroAuthRecord,
) -> Response {
    let account = match new_admin_kiro_account_from_auth(auth, now_ms()) {
        Ok(account) => account,
        Err(response) => return response.into_response(),
    };
    let account_name = account.name.clone();
    match state
        .admin_kiro_account_store
        .create_admin_kiro_account(account)
        .await
    {
        Ok(account) => {
            tracing::info!(
                account_name = %account.name,
                auth_method = %account.auth_method,
                source = account.source.as_deref().unwrap_or("unknown"),
                region = account.region.as_deref().unwrap_or(""),
                pool_strategy = %account.pool_strategy,
                disabled = account.disabled,
                "saved kiro account"
            );
            sync_kiro_status_after_account_update(&state, &account).await;
            Json(account).into_response()
        },
        Err(err) => {
            tracing::warn!(account_name = %account_name, "failed to save kiro account: {err:#}");
            internal_error("Failed to save Kiro account").into_response()
        },
    }
}

pub(crate) async fn sync_kiro_status_after_account_update(
    state: &HttpState,
    account: &core_store::AdminKiroAccount,
) {
    if account.disabled {
        let now = now_ms();
        let refresh_interval_seconds = account.cache.refresh_interval_seconds;
        let update = core_store::AdminKiroStatusCacheUpdate {
            account_name: account.name.clone(),
            balance: None,
            refreshed_at_ms: now,
            expires_at_ms: now
                .saturating_add((refresh_interval_seconds as i64).saturating_mul(1000)),
            cache: core_store::AdminKiroCacheView {
                status: KEY_STATUS_DISABLED.to_string(),
                refresh_interval_seconds,
                last_checked_at: Some(now),
                last_success_at: account.cache.last_success_at,
                error_message: None,
            },
            last_error: None,
        };
        if let Err(err) = state
            .admin_kiro_account_store
            .save_admin_kiro_status_cache(update)
            .await
        {
            tracing::warn!(
                account_name = %account.name,
                "failed to persist disabled Kiro status after account update: {err:#}"
            );
        }
        return;
    }

    let route = match state
        .admin_kiro_account_store
        .resolve_admin_kiro_account_route(&account.name)
        .await
    {
        Ok(Some(route)) => route,
        Ok(None) => return,
        Err(err) => {
            tracing::warn!(
                account_name = %account.name,
                "failed to resolve Kiro route after account update: {err:#}"
            );
            return;
        },
    };
    let route_store = state.provider_state.route_store();
    if let Err(err) =
        kiro_status::refresh_and_persist_route_status(&route, route_store.as_ref(), false).await
    {
        tracing::warn!(
            account_name = %account.name,
            "failed to refresh cached Kiro status after account update: {err:#}"
        );
    }
}

pub(crate) fn normalize_kiro_account_patch(
    request: PatchKiroAccountRequest,
) -> Result<core_store::AdminKiroAccountPatch, AdminHttpError> {
    let status = request
        .status
        .as_deref()
        .map(normalize_status)
        .transpose()?;
    validate_kiro_channel_limit_inputs(
        request.kiro_channel_max_concurrency,
        request.kiro_channel_rpm_limit,
        request.kiro_channel_min_start_interval_ms,
    )?;
    if let Some(value) = request.minimum_remaining_credits_before_block {
        if !value.is_finite() || value < 0.0 {
            return Err(bad_request("minimum_remaining_credits_before_block must be >= 0"));
        }
    }
    if let Some(Some(value)) = request.manual_usage_limit {
        if !value.is_finite() || value < 0.0 {
            return Err(bad_request("manual_usage_limit must be >= 0"));
        }
    }
    let pool_strategy = request
        .pool_strategy
        .as_deref()
        .map(normalize_kiro_pool_strategy_input)
        .transpose()?;
    let proxy_mode = request
        .proxy_mode
        .as_deref()
        .map(normalize_proxy_mode)
        .transpose()?;
    let proxy_config_id = request
        .proxy_config_id
        .as_deref()
        .map(|value| normalize_optional_string_option(Some(value)));
    if matches!(proxy_mode.as_deref(), Some("fixed"))
        && proxy_config_id
            .as_ref()
            .and_then(|value| value.as_ref())
            .is_none()
    {
        return Err(bad_request("fixed proxy_mode requires proxy_config_id"));
    }
    Ok(core_store::AdminKiroAccountPatch {
        status,
        max_concurrency: request.kiro_channel_max_concurrency,
        rpm_limit: request.kiro_channel_rpm_limit,
        min_start_interval_ms: request.kiro_channel_min_start_interval_ms,
        minimum_remaining_credits_before_block: request.minimum_remaining_credits_before_block,
        manual_usage_limit: request.manual_usage_limit,
        pool_strategy,
        proxy_mode,
        proxy_config_id,
        updated_at_ms: now_ms(),
    })
}


pub(crate) fn validate_kiro_channel_limit_inputs(
    max_concurrency: Option<u64>,
    rpm_limit: Option<u64>,
    min_start_interval_ms: Option<u64>,
) -> Result<(), AdminHttpError> {
    if let Some(value) = max_concurrency {
        if value == 0 || value > MAX_KEY_REQUEST_MAX_CONCURRENCY {
            return Err(bad_request("kiro_channel_max_concurrency is out of range"));
        }
    }
    if let Some(value) = rpm_limit {
        validate_rpm_limit("kiro_channel_rpm_limit", value)?;
    }
    if let Some(value) = min_start_interval_ms {
        if value > MAX_KEY_REQUEST_MIN_START_INTERVAL_MS {
            return Err(bad_request("kiro_channel_min_start_interval_ms is out of range"));
        }
    }
    Ok(())
}


pub(crate) fn admin_kiro_balance_from_usage(
    usage: &llm_access_kiro::wire::UsageLimitsResponse,
) -> core_store::AdminKiroBalanceView {
    let usage_limit = usage.usage_limit();
    let current_usage = usage.current_usage();
    core_store::AdminKiroBalanceView {
        current_usage,
        usage_limit,
        remaining: (usage_limit - current_usage).max(0.0),
        upstream_usage_limit: None,
        upstream_current_usage: None,
        local_credit_usage: None,
        local_credit_missing_events: None,
        local_credit_history_complete: None,
        manual_usage_limit: None,
        next_reset_at: usage
            .usage_breakdown_list
            .first()
            .and_then(|item| item.next_date_reset.or(usage.next_date_reset))
            .map(|value| value as i64),
        subscription_title: usage.subscription_title().map(ToString::to_string),
        user_id: usage.user_id().map(ToString::to_string),
    }
}


pub(crate) fn parse_kiro_cache_kmodels_json(value: &str) -> anyhow::Result<BTreeMap<String, f64>> {
    let map: BTreeMap<String, f64> = serde_json::from_str(value)?;
    anyhow::ensure!(!map.is_empty(), "kmodel map must not be empty");
    for (model, coeff) in &map {
        anyhow::ensure!(!model.trim().is_empty(), "kmodel entry has empty model name");
        anyhow::ensure!(
            coeff.is_finite() && *coeff > 0.0,
            "kmodel entry `{model}` must be a positive finite number"
        );
    }
    Ok(map)
}

pub(crate) fn parse_kiro_billable_model_multipliers_json(
    value: &str,
) -> anyhow::Result<BTreeMap<String, f64>> {
    llm_access_core::store::parse_kiro_billable_model_multipliers_with_defaults(value)
}

pub(crate) fn parse_kiro_cache_policy_json(value: &str) -> anyhow::Result<KiroCachePolicy> {
    let policy: KiroCachePolicy = serde_json::from_str(value)?;
    validate_kiro_cache_policy(&policy)?;
    Ok(policy)
}
