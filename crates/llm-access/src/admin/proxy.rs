//! Proxy configuration, binding, traffic refresh, and connectivity probes.

use super::*;

pub(crate) async fn list_llm_gateway_proxy_configs(
    State(state): State<HttpState>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let proxy_config_scope = admin_proxy_config_scope_view(&state).await;
    match state.admin_proxy_store.list_admin_proxy_configs().await {
        Ok(proxy_configs) => Json(AdminProxyConfigsResponse {
            proxy_config_scope,
            proxy_configs,
            generated_at: now_ms(),
        })
        .into_response(),
        Err(_) => internal_error("Failed to list llm gateway proxy configs").into_response(),
    }
}

pub(crate) async fn create_llm_gateway_proxy_config(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Json(request): Json<CreateLlmGatewayProxyConfigRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    if !admin_proxy_config_scope_view(&state)
        .await
        .can_edit_slot_metadata
    {
        return bad_request("proxy slots can only be created on the core node").into_response();
    }
    let name = match normalize_name(&request.name) {
        Ok(name) => name,
        Err(response) => return response.into_response(),
    };
    let proxy_url = match normalize_required_proxy_url(&request.proxy_url) {
        Ok(proxy_url) => proxy_url,
        Err(response) => return response.into_response(),
    };
    let proxy = NewAdminProxyConfig {
        id: generate_id("llm-proxy"),
        name,
        proxy_url,
        proxy_username: normalize_optional_string_option(request.proxy_username.as_deref()),
        proxy_password: normalize_optional_string_option(request.proxy_password.as_deref()),
        created_at_ms: now_ms(),
    };
    match state
        .admin_proxy_store
        .create_admin_proxy_config(proxy)
        .await
    {
        Ok(proxy) => Json(proxy).into_response(),
        Err(_) => internal_error("Failed to create llm gateway proxy config").into_response(),
    }
}

pub(crate) async fn patch_llm_gateway_proxy_config(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(proxy_id): Path<String>,
    Json(request): Json<PatchLlmGatewayProxyConfigRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    if request.name.is_some()
        && !admin_proxy_config_scope_view(&state)
            .await
            .can_edit_slot_metadata
    {
        return bad_request("proxy slot names can only be changed on the core node")
            .into_response();
    }
    let patch = match normalize_proxy_config_patch(request) {
        Ok(patch) => patch,
        Err(response) => return response.into_response(),
    };
    match state
        .admin_proxy_store
        .patch_admin_proxy_config(&proxy_id, patch)
        .await
    {
        Ok(Some(proxy)) => Json(proxy).into_response(),
        Ok(None) => not_found("LLM gateway proxy config not found").into_response(),
        Err(_) => internal_error("Failed to update llm gateway proxy config").into_response(),
    }
}

pub(crate) async fn delete_llm_gateway_proxy_config(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(proxy_id): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    if !admin_proxy_config_scope_view(&state)
        .await
        .can_edit_slot_metadata
    {
        return bad_request("proxy slots can only be deleted on the core node").into_response();
    }
    let bindings = match state.admin_proxy_store.list_admin_proxy_bindings().await {
        Ok(bindings) => bindings,
        Err(_) => {
            return internal_error("Failed to inspect llm gateway proxy bindings").into_response();
        },
    };
    if let Some(binding) = bindings
        .iter()
        .find(|binding| binding.bound_proxy_config_id.as_deref() == Some(proxy_id.as_str()))
    {
        return conflict(&format!(
            "proxy config is still bound to provider `{}`",
            binding.provider_type
        ))
        .into_response();
    }
    match state
        .admin_proxy_store
        .delete_admin_proxy_config(&proxy_id)
        .await
    {
        Ok(Some(proxy)) => Json(DeleteResponse {
            deleted: true,
            id: proxy.id,
        })
        .into_response(),
        Ok(None) => not_found("LLM gateway proxy config not found").into_response(),
        Err(_) => internal_error("Failed to delete llm gateway proxy config").into_response(),
    }
}

pub(crate) async fn reset_llm_gateway_proxy_config_override(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(proxy_id): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match state
        .admin_proxy_store
        .reset_admin_proxy_config_override(&proxy_id)
        .await
    {
        Ok(Some(proxy)) => Json(proxy).into_response(),
        Ok(None) => not_found("LLM gateway proxy config not found").into_response(),
        Err(_) => {
            internal_error("Failed to reset llm gateway proxy config override").into_response()
        },
    }
}

pub(crate) async fn list_llm_gateway_proxy_bindings(
    State(state): State<HttpState>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match state.admin_proxy_store.list_admin_proxy_bindings().await {
        Ok(bindings) => Json(AdminProxyBindingsResponse {
            bindings,
            generated_at: now_ms(),
        })
        .into_response(),
        Err(_) => internal_error("Failed to list llm gateway proxy bindings").into_response(),
    }
}

pub(crate) async fn update_llm_gateway_proxy_binding(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(provider_type): Path<String>,
    Json(request): Json<UpdateLlmGatewayProxyBindingRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    if let Err(response) = validate_provider_type(&provider_type) {
        return response.into_response();
    }
    let proxy_config_id = normalize_optional_string_option(request.proxy_config_id.as_deref());
    if let Some(proxy_id) = proxy_config_id.as_deref() {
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
            return bad_request("proxy config must be active before binding").into_response();
        }
    }
    match state
        .admin_proxy_store
        .update_admin_proxy_binding(&provider_type, proxy_config_id)
        .await
    {
        Ok(binding) => Json(binding).into_response(),
        Err(_) => internal_error("Failed to update llm gateway proxy binding").into_response(),
    }
}

pub(crate) async fn check_llm_gateway_proxy_config(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path((proxy_id, provider_type)): Path<(String, String)>,
    payload: Option<Json<CheckLlmGatewayProxyConfigRequest>>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    if let Err(response) = validate_provider_type(&provider_type) {
        return response.into_response();
    }
    let mode = match normalize_proxy_check_mode(payload.as_ref().map(|payload| &payload.0)) {
        Ok(mode) => mode,
        Err(response) => return response.into_response(),
    };
    let proxy = match state
        .admin_proxy_store
        .get_admin_proxy_config(&proxy_id)
        .await
    {
        Ok(Some(proxy)) => proxy,
        Ok(None) => return not_found("LLM gateway proxy config not found").into_response(),
        Err(_) => return internal_error("Failed to load llm gateway proxy config").into_response(),
    };
    let check_result = match mode {
        AdminProxyCheckMode::Connectivity => run_proxy_connectivity_check(&proxy, &provider_type)
            .await
            .map_err(|_| internal_error("Failed to check upstream proxy config")),
        AdminProxyCheckMode::FullChain
            if provider_type != PROVIDER_KIRO =>
        {
            Err(bad_request(
                "Managed-provider proxy checks currently support connectivity mode only",
            ))
        },
        AdminProxyCheckMode::FullChain => {
            run_proxy_full_chain_check(&state, &proxy, &provider_type).await
        },
    };
    match check_result {
        Ok(result) => {
            if let Some(update) = proxy_endpoint_check_update_from_response(&result) {
                match state
                    .admin_proxy_store
                    .record_admin_proxy_endpoint_check(update)
                    .await
                {
                    Ok(Some(_)) => {},
                    Ok(None) => {
                        return not_found("LLM gateway proxy config not found").into_response();
                    },
                    Err(err) => {
                        tracing::warn!(
                            proxy_config_id = %result.proxy_config_id,
                            provider_type = %result.provider_type,
                            "failed to persist upstream proxy check: {err:#}"
                        );
                        return internal_error("Failed to save upstream proxy check")
                            .into_response();
                    },
                }
            }
            Json(result).into_response()
        },
        Err(response) => response.into_response(),
    }
}

pub(crate) async fn refresh_llm_gateway_proxy_traffic(
    State(state): State<HttpState>,
    Path(proxy_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match state
        .admin_proxy_store
        .get_admin_proxy_config(&proxy_id)
        .await
    {
        Ok(Some(_)) => {},
        Ok(None) => return not_found("LLM gateway proxy config not found").into_response(),
        Err(_) => return internal_error("Failed to load llm gateway proxy config").into_response(),
    }
    let _permit = match acquire_admin_usage_query_permit(&state).await {
        Ok(permit) => permit,
        Err(response) => return response.into_response(),
    };
    let config = match state.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => config,
        Err(_) => return internal_error("Failed to load llm gateway config").into_response(),
    };
    let query =
        proxy_traffic_refresh_query(&proxy_id, config.usage_analytics_retention_days, now_ms());
    let snapshot = match fetch_usage_worker_proxy_traffic_snapshot(
        &state.admin_usage_http_client,
        &config.usage_query_base_url,
        &query,
    )
    .await
    {
        Ok(snapshot) => snapshot,
        Err(err) => return err.into_response(),
    };
    let retention_days = proxy_traffic_refresh_window_days(config.usage_analytics_retention_days);
    let traffic_snapshot = core_store::AdminProxyTrafficSnapshot {
        refreshed_at_ms: snapshot.generated_at_ms,
        window_start_ms: snapshot.start_ms,
        window_end_ms: snapshot.end_ms,
        retention_days,
        totals: snapshot.totals,
    };
    match state
        .admin_proxy_store
        .record_admin_proxy_traffic_snapshot(&proxy_id, traffic_snapshot.clone())
        .await
    {
        Ok(Some(_)) => Json(AdminProxyTrafficRefreshResponse {
            proxy_config_id: proxy_id,
            traffic_snapshot,
            generated_at: now_ms(),
        })
        .into_response(),
        Ok(None) => not_found("LLM gateway proxy config not found").into_response(),
        Err(err) => {
            tracing::warn!("failed to persist proxy traffic snapshot: {err:#}");
            internal_error("Failed to save proxy traffic snapshot").into_response()
        },
    }
}

pub(crate) async fn import_legacy_kiro_proxy_configs(
    State(state): State<HttpState>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match state
        .admin_proxy_store
        .import_legacy_kiro_proxy_configs()
        .await
    {
        Ok(result) => Json(AdminLegacyKiroProxyMigrationResponse {
            created_configs: result.created_configs,
            reused_configs: result.reused_configs,
            migrated_account_names: result.migrated_account_names,
            generated_at: now_ms(),
        })
        .into_response(),
        Err(_) => internal_error("Failed to import legacy Kiro proxy configs").into_response(),
    }
}


pub(crate) async fn run_proxy_connectivity_check(
    proxy: &core_store::AdminProxyConfig,
    provider_type: &str,
) -> anyhow::Result<AdminProxyCheckResponse> {
    let target_url = match provider_type {
        PROVIDER_KIRO => format!(
            "{}/getUsageLimits?origin=AI_EDITOR&resourceType=AGENTIC_REQUEST",
            crate::kiro_refresh::management_upstream_base_url("us-east-1")
        ),
        PROVIDER_CURSOR => "https://api2.cursor.sh".to_string(),
        core_store::PROVIDER_OPENCODE => "https://opencode.ai/inference/v1/models".to_string(),
        _ => unreachable!("provider type must be validated before proxy check"),
    };
    let client = build_proxy_client(proxy)?;
    let started_at = Instant::now();
    let result = client.get(&target_url).send().await;
    let target = match result {
        Ok(response) => {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            AdminProxyCheckTargetView {
                target: provider_type.to_string(),
                url: target_url,
                reachable: true,
                status_code: Some(status.as_u16()),
                latency_ms: started_at.elapsed().as_millis().min(i64::MAX as u128) as i64,
                error_message: (!status.is_success()).then(|| summarize_upstream_error_body(&body)),
            }
        },
        Err(err) => AdminProxyCheckTargetView {
            target: provider_type.to_string(),
            url: target_url,
            reachable: false,
            status_code: None,
            latency_ms: started_at.elapsed().as_millis().min(i64::MAX as u128) as i64,
            error_message: Some(err.to_string()),
        },
    };
    Ok(AdminProxyCheckResponse {
        proxy_config_id: proxy.id.clone(),
        proxy_config_name: proxy.name.clone(),
        provider_type: provider_type.to_string(),
        auth_label: "anonymous connectivity probe".to_string(),
        ok: target.reachable,
        targets: vec![target],
        checked_at: now_ms(),
    })
}

pub(crate) async fn run_proxy_full_chain_check(
    state: &HttpState,
    proxy: &core_store::AdminProxyConfig,
    provider_type: &str,
) -> Result<AdminProxyCheckResponse, AdminHttpError> {
    let spec = proxy_full_chain_probe_spec();
    let admin_key = load_full_chain_probe_key(state, spec.key_name, provider_type).await?;
    let authenticated_key = state
        .provider_state
        .authenticate_bearer_secret(&admin_key.secret)
        .await
        .map_err(|_| internal_error("Failed to authenticate real proxy probe key"))?
        .ok_or_else(|| internal_error("Real proxy probe key secret is not accepted"))?;
    if authenticated_key.key_id != admin_key.id
        || authenticated_key.provider_type != provider_type
        || authenticated_key.status != KEY_STATUS_ACTIVE
    {
        return Err(internal_error("Real proxy probe key state is inconsistent"));
    }
    let proxy_config = provider_proxy_config_from_admin(proxy);
    let request = Request::builder()
        .method(Method::POST)
        .uri(spec.path)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::USER_AGENT, "llm-access-admin-proxy-probe")
        .body(Body::from(spec.body))
        .map_err(|_| internal_error("Failed to build real proxy probe request"))?;

    let started_at = Instant::now();
    let result =
        tokio::time::timeout(Duration::from_secs(PROXY_FULL_CHAIN_CHECK_TIMEOUT_SECONDS), async {
            let response = state
                .provider_state
                .dispatch_admin_probe_with_proxy(authenticated_key, request, proxy_config)
                .await;
            let status = response.status();
            let bytes = to_bytes(response.into_body(), PROXY_FULL_CHAIN_CHECK_MAX_BODY_BYTES)
                .await
                .context("read real proxy probe response body")?;
            Ok::<_, anyhow::Error>((status, String::from_utf8_lossy(&bytes).to_string()))
        })
        .await;
    let latency_ms = started_at.elapsed().as_millis().min(i64::MAX as u128) as i64;
    let target = match result {
        Ok(Ok((status, body))) => AdminProxyCheckTargetView {
            target: provider_type.to_string(),
            url: spec.path.to_string(),
            reachable: status.is_success(),
            status_code: Some(status.as_u16()),
            latency_ms,
            error_message: (!status.is_success()).then(|| summarize_upstream_error_body(&body)),
        },
        Ok(Err(err)) => AdminProxyCheckTargetView {
            target: provider_type.to_string(),
            url: spec.path.to_string(),
            reachable: false,
            status_code: None,
            latency_ms,
            error_message: Some(err.to_string()),
        },
        Err(_) => AdminProxyCheckTargetView {
            target: provider_type.to_string(),
            url: spec.path.to_string(),
            reachable: false,
            status_code: None,
            latency_ms,
            error_message: Some(format!(
                "real gateway probe timed out after {PROXY_FULL_CHAIN_CHECK_TIMEOUT_SECONDS}s"
            )),
        },
    };
    Ok(AdminProxyCheckResponse {
        proxy_config_id: proxy.id.clone(),
        proxy_config_name: proxy.name.clone(),
        provider_type: provider_type.to_string(),
        auth_label: format!("{} real gateway probe", spec.key_name),
        ok: target.reachable,
        targets: vec![target],
        checked_at: now_ms(),
    })
}

pub(crate) struct ProxyFullChainProbeSpec {
    key_name: &'static str,
    path: &'static str,
    body: Vec<u8>,
}

pub(crate) fn proxy_full_chain_probe_spec() -> ProxyFullChainProbeSpec {
    ProxyFullChainProbeSpec {
            key_name: PROXY_FULL_CHAIN_KIRO_KEY_NAME,
            path: "/api/kiro-gateway/v1/messages",
            body: serde_json::to_vec(&serde_json::json!({
                "model": PROXY_FULL_CHAIN_KIRO_MODEL,
                "max_tokens": 1,
                "stream": true,
                "messages": [{
                    "role": "user",
                    "content": "ping"
                }]
            }))
            .expect("static kiro probe json should serialize"),
    }
}

pub(crate) async fn load_full_chain_probe_key(
    state: &HttpState,
    key_name: &str,
    provider_type: &str,
) -> Result<core_store::AdminKey, AdminHttpError> {
    let keys = state
        .admin_key_store
        .list_admin_keys()
        .await
        .map_err(|_| internal_error("Failed to load real proxy probe keys"))?;
    keys.into_iter()
        .find(|key| {
            key.name == key_name
                && key.provider_type == provider_type
                && key.status == KEY_STATUS_ACTIVE
        })
        .ok_or_else(|| {
            not_found(&format!(
                "Active {provider_type} real proxy probe key '{key_name}' not found"
            ))
        })
}

pub(crate) fn provider_proxy_config_from_admin(
    proxy: &core_store::AdminProxyConfig,
) -> core_store::ProviderProxyConfig {
    core_store::ProviderProxyConfig {
        proxy_url: proxy.proxy_url.clone(),
        proxy_username: proxy.proxy_username.clone(),
        proxy_password: proxy.proxy_password.clone(),
    }
}

pub(crate) fn normalize_probe_kiro_account_model_request(
    request: ProbeKiroAccountModelRequest,
) -> Result<NormalizedProbeKiroAccountModelRequest, AdminHttpError> {
    let model = normalize_optional_string(&request.model)
        .ok_or_else(|| bad_request("model is required"))?;
    let proxy_url = normalize_optional_string_option(request.proxy_url.as_deref());
    let proxy_username = normalize_optional_string_option(request.proxy_username.as_deref());
    let proxy_password = normalize_optional_string_option(request.proxy_password.as_deref());
    if proxy_url.is_none() && (proxy_username.is_some() || proxy_password.is_some()) {
        return Err(bad_request(
            "proxy_url is required when inline proxy credentials are provided",
        ));
    }
    Ok(NormalizedProbeKiroAccountModelRequest {
        model,
        proxy_config_id: normalize_optional_string_option(request.proxy_config_id.as_deref()),
        inline_proxy: proxy_url.map(|proxy_url| core_store::ProviderProxyConfig {
            proxy_url,
            proxy_username,
            proxy_password,
        }),
    })
}

pub(crate) fn select_admin_kiro_probe_proxy(
    inline_proxy: Option<core_store::ProviderProxyConfig>,
    proxy_config_proxy: Option<core_store::ProviderProxyConfig>,
    resolved_proxy: Option<core_store::ProviderProxyConfig>,
) -> (Option<core_store::ProviderProxyConfig>, AdminKiroProbeProxySource) {
    if let Some(proxy) = inline_proxy {
        return (Some(proxy), AdminKiroProbeProxySource::Inline);
    }
    if let Some(proxy) = proxy_config_proxy {
        return (Some(proxy), AdminKiroProbeProxySource::ProxyConfig);
    }
    if let Some(proxy) = resolved_proxy {
        return (Some(proxy), AdminKiroProbeProxySource::Resolved);
    }
    (None, AdminKiroProbeProxySource::None)
}

pub(crate) async fn resolve_admin_kiro_probe_proxy(
    state: &HttpState,
    route: &core_store::ProviderKiroRoute,
    request: &NormalizedProbeKiroAccountModelRequest,
) -> Result<(Option<core_store::ProviderProxyConfig>, AdminKiroProbeProxySource), AdminHttpError> {
    let proxy_config_proxy = if let Some(proxy_id) = request.proxy_config_id.as_deref() {
        let proxy = match state
            .admin_proxy_store
            .get_admin_proxy_config(proxy_id)
            .await
        {
            Ok(Some(proxy)) => proxy,
            Ok(None) => return Err(not_found("LLM gateway proxy config not found")),
            Err(_) => return Err(internal_error("Failed to load llm gateway proxy config")),
        };
        if proxy.status != KEY_STATUS_ACTIVE {
            return Err(bad_request("proxy config must be active before probing"));
        }
        Some(provider_proxy_config_from_admin(&proxy))
    } else {
        None
    };
    Ok(select_admin_kiro_probe_proxy(
        request.inline_proxy.clone(),
        proxy_config_proxy,
        route.proxy.clone(),
    ))
}

pub(crate) fn build_direct_kiro_model_probe_request(
    model: &str,
) -> llm_access_kiro::canonical::Conversation {
    let id = format!("admin-model-probe-{}", uuid::Uuid::new_v4().simple());
    llm_access_kiro::canonical::Conversation::single(
        model,
        &id,
        ADMIN_KIRO_MODEL_PROBE_PROMPT.into(),
    )
}

pub(crate) fn kiro_probe_eventstream_error_message(
    events: &[llm_access_kiro::wire::Event],
) -> Option<String> {
    for event in events {
        match event {
            llm_access_kiro::wire::Event::RuntimeError {
                kind,
                error,
            } => {
                return Some(format!(
                    "Kiro model probe runtime error {}: {}",
                    kind.code(),
                    summarize_upstream_error_body(&error.message)
                ));
            },
            llm_access_kiro::wire::Event::Error {
                error_code,
                error_message,
            } => {
                return Some(format!(
                    "Kiro model probe stream error {error_code}: {}",
                    summarize_upstream_error_body(error_message)
                ));
            },
            llm_access_kiro::wire::Event::Exception {
                exception_type,
                message,
            } => {
                return Some(format!(
                    "Kiro model probe stream exception {exception_type}: {}",
                    summarize_upstream_error_body(message)
                ));
            },
            _ => {},
        }
    }
    None
}

/// An HTTP success is not a capability check. Verify protocol evidence only:
/// the assistant's prose is neither a model identifier nor a health signal.
pub(crate) fn verify_kiro_probe(
    protocol: llm_access_kiro::canonical::Protocol,
    bytes: &[u8],
    requested: &str,
) -> Result<bool, String> {
    use llm_access_kiro::{
        inference::{same_reported_model, Decoder},
        wire::Event,
    };
    let mut decoder = Decoder::new(protocol);
    let mut events = decoder
        .push(bytes)
        .map_err(|_| "invalid Kiro model probe stream")?;
    events.extend(
        decoder
            .finish()
            .map_err(|_| "incomplete Kiro model probe stream")?,
    );
    if let Some(error) = kiro_probe_eventstream_error_message(&events) {
        return Err(error);
    }
    let mut has_output = false;
    let mut identified = false;
    let mut confirm = |actual: &str| -> Result<(), String> {
        let actual = actual.trim();
        if actual.is_empty() {
            return Ok(());
        }
        if !same_reported_model(requested, actual) {
            return Err("Kiro model probe returned a different model".into());
        }
        identified = true;
        Ok(())
    };
    if let Decoder::Responses(response) = &decoder {
        for model in response.reported_models().into_iter().flatten() {
            confirm(model)?;
        }
    }
    for event in &events {
        match event {
            Event::AssistantResponse(message) => {
                has_output |= !message.content.trim().is_empty();
                if let Some(model) = &message.model_id {
                    confirm(model)?;
                }
            },
            Event::Metadata(meta)
                if meta.refusal().is_some()
                    || meta
                        .stop_details
                        .as_ref()
                        .is_some_and(|d| d.responses_refusal.is_some())
                    || meta
                        .stop_reason
                        .as_deref()
                        .is_some_and(|reason| !reason.eq_ignore_ascii_case("end_turn")) =>
            {
                return Err("Kiro model probe was refused or not completed".into());
            },
            Event::PendingTool {
                ..
            }
            | Event::ToolUse(_)
            | Event::ToolResult(_) => {
                return Err("Kiro model probe returned an unexpected tool".into());
            },
            _ => {},
        }
    }
    if !has_output {
        return Err("Kiro model probe returned no text".into());
    }
    Ok(identified)
}


pub(crate) fn normalize_proxy_check_mode(
    request: Option<&CheckLlmGatewayProxyConfigRequest>,
) -> Result<AdminProxyCheckMode, AdminHttpError> {
    let Some(mode) = request
        .and_then(|request| request.mode.as_deref())
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(AdminProxyCheckMode::Connectivity);
    };
    match mode {
        "connectivity" => Ok(AdminProxyCheckMode::Connectivity),
        "full_chain" | "real" | "real_gateway" => Ok(AdminProxyCheckMode::FullChain),
        _ => Err(bad_request("unknown proxy check mode")),
    }
}

pub(crate) fn proxy_endpoint_check_update_from_response(
    response: &AdminProxyCheckResponse,
) -> Option<core_store::AdminProxyEndpointCheckUpdate> {
    let target = response.targets.first()?;
    Some(core_store::AdminProxyEndpointCheckUpdate {
        proxy_config_id: response.proxy_config_id.clone(),
        provider_type: response.provider_type.clone(),
        target_url: target.url.clone(),
        reachable: target.reachable,
        status_code: target.status_code,
        latency_ms: target.latency_ms.max(0),
        error_message: target.error_message.clone(),
        checked_at_ms: response.checked_at,
    })
}

pub(crate) fn build_proxy_client(
    proxy: &core_store::AdminProxyConfig,
) -> anyhow::Result<reqwest::Client> {
    let proxy = provider_proxy_config_from_admin(proxy);
    llm_access_support::provider_http::apply_provider_proxy(
        reqwest::Client::builder(),
        Some(&proxy),
    )?
    .redirect(reqwest::redirect::Policy::none())
    .connect_timeout(Duration::from_secs(15))
    .timeout(Duration::from_secs(PROXY_CONNECTIVITY_CHECK_TIMEOUT_SECONDS))
    .build()
    .map_err(Into::into)
}

pub(crate) fn summarize_upstream_error_body(body: &str) -> String {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        "empty body".to_string()
    } else {
        trimmed.chars().take(200).collect()
    }
}
pub(crate) fn normalize_required_proxy_url(raw: &str) -> Result<String, AdminHttpError> {
    let value = raw.trim();
    if value.is_empty() {
        return Err(bad_request("proxy_url is required"));
    }
    let parsed =
        url::Url::parse(value).map_err(|_| bad_request("proxy_url must be a valid URL"))?;
    if !matches!(parsed.scheme(), "http" | "https" | "socks5" | "socks5h") {
        return Err(bad_request("proxy_url scheme must be http, https, socks5, or socks5h"));
    }
    if parsed.host_str().is_none() {
        return Err(bad_request("proxy_url must include a host"));
    }
    Ok(value.to_string())
}

pub(crate) fn normalize_proxy_config_patch(
    request: PatchLlmGatewayProxyConfigRequest,
) -> Result<AdminProxyConfigPatch, AdminHttpError> {
    let name = request.name.as_deref().map(normalize_name).transpose()?;
    let proxy_url = request
        .proxy_url
        .as_deref()
        .map(normalize_required_proxy_url)
        .transpose()?;
    let status = request
        .status
        .as_deref()
        .map(normalize_status)
        .transpose()?;
    Ok(AdminProxyConfigPatch {
        name,
        proxy_url,
        proxy_username: request
            .proxy_username
            .as_deref()
            .map(|value| normalize_optional_string_option(Some(value))),
        proxy_password: request
            .proxy_password
            .as_deref()
            .map(|value| normalize_optional_string_option(Some(value))),
        status,
        updated_at_ms: now_ms(),
    })
}


pub(crate) async fn admin_proxy_config_scope_view(state: &HttpState) -> AdminProxyConfigScopeView {
    match state.cluster_state.as_ref() {
        Some(cluster_state) => {
            let snapshot = cluster_state.snapshot().await;
            let is_core = snapshot.node.node_class == crate::cluster::NodeClass::Core;
            AdminProxyConfigScopeView {
                node_id: snapshot.node.node_id,
                is_core,
                can_edit_slot_metadata: is_core,
            }
        },
        None => AdminProxyConfigScopeView {
            node_id: "core".to_string(),
            is_core: true,
            can_edit_slot_metadata: true,
        },
    }
}
