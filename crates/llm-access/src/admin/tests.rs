use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};

use super::*;

#[test]
fn normalize_model_token_price_preserves_four_rates() {
    let price = normalize_upsert_model_token_price(UpsertModelTokenPriceRequest {
        provider_type: " codex ".to_string(),
        model: " gpt-5.6-sol ".to_string(),
        input_price_per_million_usd: 5.0,
        cached_input_price_per_million_usd: 0.5,
        cache_write_input_price_per_million_usd: 6.25,
        output_price_per_million_usd: 30.0,
    })
    .expect("valid model price");

    assert_eq!(price.provider_type, ProviderType::Codex);
    assert_eq!(price.model, "gpt-5.6-sol");
    assert_eq!(price.input_price_per_million_usd, 5.0);
    assert_eq!(price.cached_input_price_per_million_usd, 0.5);
    assert_eq!(price.cache_write_input_price_per_million_usd, 6.25);
    assert_eq!(price.output_price_per_million_usd, 30.0);
}

#[test]
fn normalize_model_token_price_rejects_non_finite_rates() {
    let error = normalize_upsert_model_token_price(UpsertModelTokenPriceRequest {
        provider_type: "kiro".to_string(),
        model: "claude-sonnet-5".to_string(),
        input_price_per_million_usd: f64::NAN,
        cached_input_price_per_million_usd: 0.2,
        cache_write_input_price_per_million_usd: 2.5,
        output_price_per_million_usd: 10.0,
    })
    .expect_err("NaN price should be rejected");

    assert!(error.message.contains("input_price_per_million_usd"));
}

#[test]
fn normalize_model_token_price_rejects_whitespace_in_model_id() {
    let error = normalize_upsert_model_token_price(UpsertModelTokenPriceRequest {
        provider_type: "kiro".to_string(),
        model: "claude sonnet".to_string(),
        input_price_per_million_usd: 2.0,
        cached_input_price_per_million_usd: 0.2,
        cache_write_input_price_per_million_usd: 2.5,
        output_price_per_million_usd: 10.0,
    })
    .expect_err("whitespace in model id should be rejected");

    assert!(error.message.contains("whitespace"));
}

#[test]
fn next_admin_kiro_system_prompt_keeps_current_when_blank() {
    let current = Some("keep me".to_string());
    assert_eq!(next_admin_kiro_system_prompt(current.clone(), None, false).expect("omit"), current);
    assert_eq!(
        next_admin_kiro_system_prompt(current.clone(), Some(String::new()), false)
            .expect("empty string"),
        current
    );
    assert_eq!(
        next_admin_kiro_system_prompt(current.clone(), Some("  new prompt  ".to_string()), false)
            .expect("replacement")
            .as_deref(),
        Some("  new prompt  ")
    );
    assert_eq!(
        next_admin_kiro_system_prompt(current, Some("ignore me".to_string()), true).expect("clear"),
        None
    );
}

#[test]
fn reset_credit_actor_fingerprint_never_contains_admin_secret() {
    let mut headers = HeaderMap::new();
    headers.insert("x-admin-token", header::HeaderValue::from_static("top-secret-admin"));

    let fingerprint = reset_credit_actor_fingerprint(&headers, Some("top-secret-admin"));
    assert!(fingerprint.starts_with("sha256:"));
    assert!(!fingerprint.contains("top-secret-admin"));
    assert_ne!(fingerprint, "top-secret-admin");

    assert_eq!(
        reset_credit_actor_fingerprint(&HeaderMap::new(), Some("top-secret-admin")),
        "local-admin"
    );
}

#[test]
fn reset_credit_client_ip_trusts_forwarded_headers_only_from_loopback_peer() {
    let mut headers = HeaderMap::new();
    headers.insert("x-forwarded-for", header::HeaderValue::from_static("198.51.100.40, 127.0.0.1"));

    let remote_peer = "203.0.113.9:43210".parse::<SocketAddr>().expect("peer");
    assert_eq!(reset_credit_client_ip(&headers, Some(remote_peer)).as_deref(), Some("203.0.113.9"));

    let loopback_peer = "127.0.0.1:43210".parse::<SocketAddr>().expect("peer");
    assert_eq!(
        reset_credit_client_ip(&headers, Some(loopback_peer)).as_deref(),
        Some("198.51.100.40")
    );

    assert_eq!(reset_credit_client_ip(&headers, None), None);
}

#[test]
fn reset_credit_consume_access_requires_valid_token_or_loopback_socket_peer() {
    let remote_peer = "203.0.113.9:43210".parse::<SocketAddr>().expect("peer");
    let loopback_peer = "127.0.0.1:43210".parse::<SocketAddr>().expect("peer");
    let mut forged_forwarding_headers = HeaderMap::new();
    forged_forwarding_headers
        .insert("x-forwarded-for", header::HeaderValue::from_static("127.0.0.1"));

    assert!(ensure_reset_credit_consume_access(
        &forged_forwarding_headers,
        Some(remote_peer),
        None,
    )
    .is_err());
    assert!(
        ensure_reset_credit_consume_access(&HeaderMap::new(), Some(loopback_peer), None).is_ok()
    );

    let mut proxied_public_request = HeaderMap::new();
    proxied_public_request
        .insert("x-forwarded-for", header::HeaderValue::from_static("203.0.113.10"));
    assert!(
        ensure_reset_credit_consume_access(&proxied_public_request, Some(loopback_peer), None,)
            .is_err()
    );

    let mut token_headers = HeaderMap::new();
    token_headers.insert("x-admin-token", header::HeaderValue::from_static("configured-secret"));
    assert!(ensure_reset_credit_consume_access(
        &token_headers,
        Some(remote_peer),
        Some("configured-secret"),
    )
    .is_ok());
}

#[tokio::test]
async fn reset_credit_terminal_error_response_preserves_replayed_flag() {
    let response =
        codex_reset_credit_service_error_response(ResetCreditConsumeServiceError::Upstream {
            error: "Codex reset-credit upstream returned HTTP 400".to_string(),
            replayed: true,
            retryable: false,
        });

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let value: serde_json::Value = serde_json::from_slice(&body).expect("JSON response");
    assert_eq!(value["replayed"], true);
    assert_eq!(value["retryable"], false);
}

fn test_jwt(payload: serde_json::Value) -> String {
    let encoded =
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload).expect("serialize test jwt payload"));
    format!("header.{encoded}.sig")
}

fn sample_account_contribution_request(
    requester_email: &str,
) -> core_store::AdminAccountContributionRequest {
    core_store::AdminAccountContributionRequest {
        request_id: "req-1".to_string(),
        account_name: "codex-alpha".to_string(),
        account_id: Some("acct-alpha".to_string()),
        id_token: "id-token".to_string(),
        access_token: "access-token".to_string(),
        refresh_token: "refresh-token".to_string(),
        requester_email: requester_email.to_string(),
        contributor_message: "thanks".to_string(),
        github_id: Some("octocat".to_string()),
        frontend_page_url: Some("https://example.com/llm-access".to_string()),
        status: core_store::PUBLIC_ACCOUNT_CONTRIBUTION_STATUS_VALIDATED.to_string(),
        client_ip: "127.0.0.1".to_string(),
        ip_region: "Local".to_string(),
        admin_note: None,
        failure_reason: None,
        imported_account_name: Some("codex-alpha".to_string()),
        issued_key_id: Some("llm-key-1".to_string()),
        issued_key_name: Some("contrib-req-1".to_string()),
        created_at: 10,
        updated_at: 10,
        processed_at: Some(10),
    }
}

fn empty_key_patch_request() -> PatchLlmGatewayKeyRequest {
    PatchLlmGatewayKeyRequest {
        name: None,
        status: None,
        public_visible: None,
        quota_billable_limit: None,
        route_strategy: None,
        account_group_id: None,
        fixed_account_name: None,
        auto_account_names: None,
        preferred_pool_strategy: None,
        kiro_anthropic_upstream_pool_mode: None,
        model_name_map: None,
        kiro_model_group_preferences: None,
        kiro_model_channel_preferences: None,
        request_max_concurrency: None,
        request_min_start_interval_ms: None,
        request_max_concurrency_unlimited: false,
        request_min_start_interval_ms_unlimited: false,
        moderation_enabled: None,
        moderation_fallback_enabled: None,
        codex_fallback: None,
        cursor_cache_hit_rate_bps: None,
        reasoning_effort: None,
        reasoning_mode: None,
        codex_fast_enabled: None,
        codex_fast_mode: None,
        codex_responses_lite_enabled: None,
        codex_strip_encrypted_content: None,
        codex_full_request_logging_enabled: None,
        codex_account_rpm_exempt: None,
        codex_strict_session_rejection_enabled: None,
        codex_image_generation_enabled: None,
        codex_image_standalone_generation_enabled: None,
        codex_image_direct_generation_enabled: None,
        kiro_request_validation_enabled: None,
        kiro_cache_estimation_enabled: None,
        kiro_zero_cache_debug_enabled: None,
        kiro_full_request_logging_enabled: None,
        kiro_policy_fallback_enabled: None,
        kiro_policy_fallback_model: None,
        kiro_remote_media_resolution_enabled: None,
        kiro_latency_routing_enabled: None,
        kiro_thinking_guard_enabled: None,
        kiro_context_compaction_enabled: None,
        kiro_claude_auto_approve_enabled: None,
        kiro_image_pruning_enabled: None,
        kiro_low_load_routing_enabled: None,
        kiro_cache_policy_override_json: None,
        kiro_billable_model_multipliers_override_json: None,
    }
}

fn sample_kiro_key(policy_override_json: Option<String>) -> core_store::AdminKey {
    core_store::AdminKey {
        id: "kiro-key-test".to_string(),
        name: "Kiro test".to_string(),
        secret: "sk-test".to_string(),
        key_hash: "hash-test".to_string(),
        status: KEY_STATUS_ACTIVE.to_string(),
        provider_type: PROVIDER_KIRO.to_string(),
        public_visible: true,
        quota_billable_limit: 1_000_000,
        usage_input_uncached_tokens: 0,
        usage_input_cached_tokens: 0,
        usage_output_tokens: 0,
        usage_credit_total: 0.0,
        usage_credit_missing_events: 0,
        codex_image_usage_tokens: 0,
        codex_image_usage_missing_events: 0,
        codex_image_last_used_at: None,
        remaining_billable: 1_000_000,
        last_used_at: None,
        created_at: 10,
        updated_at: 10,
        route_strategy: Some("auto".to_string()),
        account_group_id: None,
        fixed_account_name: None,
        auto_account_names: None,
        preferred_pool_strategy: core_store::default_kiro_pool_strategy(),
        model_name_map: None,
        kiro_model_group_preferences: BTreeMap::new(),
        kiro_model_channel_preferences: BTreeMap::new(),
        request_max_concurrency: None,
        request_min_start_interval_ms: None,
        moderation_enabled: true,
        moderation_fallback_enabled: false,
        codex_fallback: Default::default(),
        cursor_cache_hit_rate_bps: 0,
        reasoning_effort: Default::default(),
        reasoning_mode: Default::default(),
        codex_fast_enabled: true,
        codex_fast_mode: llm_access_core::store::CodexFastMode::Passthrough,
        codex_responses_lite_enabled: true,
        codex_strip_encrypted_content: false,
        codex_full_request_logging_enabled: false,
        codex_account_rpm_exempt: false,
        codex_strict_session_rejection_enabled: false,
        codex_image_generation_enabled: false,
        codex_image_standalone_generation_enabled: false,
        codex_image_direct_generation_enabled: false,
        kiro_request_validation_enabled: true,
        kiro_cache_estimation_enabled: true,
        kiro_zero_cache_debug_enabled: false,
        kiro_full_request_logging_enabled: false,
        kiro_policy_fallback_enabled: false,
        kiro_policy_fallback_model: core_store::default_kiro_policy_fallback_model(),
        kiro_remote_media_resolution_enabled: false,
        kiro_latency_routing_enabled: true,
        kiro_thinking_guard_enabled: false,
        kiro_context_compaction_enabled: false,
        kiro_claude_auto_approve_enabled: false,
        kiro_image_pruning_enabled: false,
        kiro_low_load_routing_enabled: true,
        kiro_cache_policy_override_json: policy_override_json,
        kiro_billable_model_multipliers_override_json: None,
        kiro_anthropic_upstream_pool_mode: core_store::default_anthropic_upstream_pool_mode(),
        effective_kiro_cache_policy_json: "{}".to_string(),
        uses_global_kiro_cache_policy: true,
        effective_kiro_billable_model_multipliers_json:
            core_store::default_kiro_billable_model_multipliers_json(),
        uses_global_kiro_billable_model_multipliers: true,
        kiro_candidate_credit_summary: None,
    }
}

fn sample_kiro_account(name: &str, remaining: f64, limit: f64) -> core_store::AdminKiroAccount {
    core_store::AdminKiroAccount {
        name: name.to_string(),
        auth_method: "oauth".to_string(),
        provider: Some("aws".to_string()),
        upstream_user_id: Some(format!("user-{name}")),
        email: None,
        expires_at: None,
        profile_arn: None,
        has_refresh_token: true,
        disabled: false,
        disabled_reason: None,
        issue_kind: None,
        issue_summary: None,
        issue_at_ms: None,
        source: None,
        source_db_path: None,
        last_imported_at: None,
        subscription_title: Some("Pro".to_string()),
        region: Some("us-east-1".to_string()),
        auth_region: Some("us-east-1".to_string()),
        api_region: Some("us-east-1".to_string()),
        machine_id: None,
        kiro_channel_max_concurrency: 1,
        kiro_channel_rpm_limit: core_store::DEFAULT_KIRO_CHANNEL_RPM_LIMIT,
        kiro_channel_min_start_interval_ms: 0,
        minimum_remaining_credits_before_block: 0.0,
        manual_usage_limit: None,
        pool_strategy: core_store::default_kiro_pool_strategy(),
        proxy_mode: "inherit".to_string(),
        proxy_config_id: None,
        effective_proxy_source: "inherit".to_string(),
        effective_proxy_url: None,
        effective_proxy_config_name: None,
        proxy_url: None,
        balance: Some(core_store::AdminKiroBalanceView {
            current_usage: (limit - remaining).max(0.0),
            usage_limit: limit,
            remaining,
            upstream_usage_limit: None,
            upstream_current_usage: None,
            local_credit_usage: None,
            local_credit_missing_events: None,
            local_credit_history_complete: None,
            manual_usage_limit: None,
            next_reset_at: None,
            subscription_title: Some("Pro".to_string()),
            user_id: Some(format!("user-{name}")),
        }),
        cache: core_store::AdminKiroCacheView::default(),
    }
}

fn sample_kiro_group(id: &str, account_names: &[&str]) -> core_store::AdminAccountGroup {
    core_store::AdminAccountGroup {
        id: id.to_string(),
        provider_type: PROVIDER_KIRO.to_string(),
        name: id.to_string(),
        account_names: account_names
            .iter()
            .map(|name| (*name).to_string())
            .collect(),
        created_at: 1,
        updated_at: 1,
    }
}

fn sample_provider_proxy(url: &str) -> core_store::ProviderProxyConfig {
    core_store::ProviderProxyConfig {
        proxy_url: url.to_string(),
        proxy_username: None,
        proxy_password: None,
    }
}

#[test]
fn normalize_probe_kiro_account_model_request_accepts_inline_proxy() {
    let request = ProbeKiroAccountModelRequest {
        model: " claude-opus-4-8 ".to_string(),
        proxy_config_id: Some("  proxy-1 ".to_string()),
        proxy_url: Some(" http://127.0.0.1:7890 ".to_string()),
        proxy_username: Some(" user ".to_string()),
        proxy_password: Some(" pass ".to_string()),
    };

    let normalized =
        normalize_probe_kiro_account_model_request(request).expect("request should normalize");

    assert_eq!(normalized.model, "claude-opus-4-8");
    assert_eq!(normalized.proxy_config_id.as_deref(), Some("proxy-1"));
    assert_eq!(
        normalized.inline_proxy,
        Some(core_store::ProviderProxyConfig {
            proxy_url: "http://127.0.0.1:7890".to_string(),
            proxy_username: Some("user".to_string()),
            proxy_password: Some("pass".to_string()),
        })
    );
}

#[test]
fn normalize_probe_kiro_account_model_request_rejects_proxy_auth_without_url() {
    let err = normalize_probe_kiro_account_model_request(ProbeKiroAccountModelRequest {
        model: "claude-opus-4-8".to_string(),
        proxy_config_id: None,
        proxy_url: None,
        proxy_username: Some("user".to_string()),
        proxy_password: None,
    })
    .expect_err("inline proxy credentials without url must fail");

    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert!(err.message.contains("proxy_url"));
}

#[test]
fn build_direct_kiro_model_probe_request_preserves_requested_model_id() {
    let request = build_direct_kiro_model_probe_request(
        "claude-opus-4-8",
        Some("arn:aws:codewhisperer:us-east-1:123456789012:profile/test".to_string()),
    );

    assert_eq!(
        request
            .conversation_state
            .current_message
            .user_input_message
            .model_id,
        "claude-opus-4-8"
    );
    assert_eq!(
        request
            .conversation_state
            .current_message
            .user_input_message
            .content,
        ADMIN_KIRO_MODEL_PROBE_PROMPT
    );
    assert_eq!(request.conversation_state.chat_trigger_type.as_deref(), Some("MANUAL"));
    assert!(request.conversation_state.history.is_empty());
    assert_eq!(
        request.profile_arn.as_deref(),
        Some("arn:aws:codewhisperer:us-east-1:123456789012:profile/test")
    );
}

#[test]
fn select_admin_kiro_probe_proxy_prefers_inline_then_proxy_config_then_resolved() {
    let inline_proxy = sample_provider_proxy("http://inline:7890");
    let proxy_config_proxy = sample_provider_proxy("http://config:7890");
    let resolved_proxy = sample_provider_proxy("http://resolved:7890");

    let (selected, source) = select_admin_kiro_probe_proxy(
        Some(inline_proxy.clone()),
        Some(proxy_config_proxy.clone()),
        Some(resolved_proxy.clone()),
    );
    assert_eq!(selected, Some(inline_proxy));
    assert_eq!(source, AdminKiroProbeProxySource::Inline);

    let (selected, source) = select_admin_kiro_probe_proxy(
        None,
        Some(proxy_config_proxy.clone()),
        Some(resolved_proxy.clone()),
    );
    assert_eq!(selected, Some(proxy_config_proxy));
    assert_eq!(source, AdminKiroProbeProxySource::ProxyConfig);

    let (selected, source) =
        select_admin_kiro_probe_proxy(None, None, Some(resolved_proxy.clone()));
    assert_eq!(selected, Some(resolved_proxy));
    assert_eq!(source, AdminKiroProbeProxySource::Resolved);

    let (selected, source) = select_admin_kiro_probe_proxy(None, None, None);
    assert_eq!(selected, None);
    assert_eq!(source, AdminKiroProbeProxySource::None);
}

#[test]
fn kiro_probe_eventstream_error_message_prefers_stream_errors() {
    let message = kiro_probe_eventstream_error_message(&[
        llm_access_kiro::wire::Event::Unknown {},
        llm_access_kiro::wire::Event::Error {
            error_code: "InvalidModel".to_string(),
            error_message: r#"{"message":"model is not supported"}"#.to_string(),
        },
    ])
    .expect("stream error should be surfaced");

    assert!(message.contains("InvalidModel"));
    assert!(message.contains("model is not supported"));
}

#[test]
fn normalize_key_patch_accepts_partial_kiro_cache_policy_override() {
    let mut request = empty_key_patch_request();
    request.kiro_cache_policy_override_json = Some(Some(
        r#"{"small_input_high_credit_boost":{"target_input_tokens":50000}}"#.to_string(),
    ));

    let patch = normalize_key_patch(request).expect("partial override should be accepted");

    assert!(patch
        .kiro_cache_policy_override_json
        .as_ref()
        .and_then(|value| value.as_ref())
        .is_some_and(|json| json.contains("target_input_tokens")));
}

#[test]
fn normalize_key_patch_accepts_kiro_full_request_logging_toggle() {
    let mut request = empty_key_patch_request();
    request.kiro_full_request_logging_enabled = Some(true);

    let patch = normalize_key_patch(request).expect("full request logging toggle");

    assert_eq!(patch.kiro_full_request_logging_enabled, Some(true));
}

#[test]
fn normalize_key_patch_accepts_kiro_policy_fallback_settings() {
    let mut request = empty_key_patch_request();
    request.kiro_policy_fallback_enabled = Some(true);
    request.kiro_policy_fallback_model = Some("  claude-opus-4-6  ".to_string());

    let patch = normalize_key_patch(request).expect("Kiro policy fallback settings");

    assert_eq!(patch.kiro_policy_fallback_enabled, Some(true));
    assert_eq!(patch.kiro_policy_fallback_model.as_deref(), Some("claude-opus-4-6"));
}

#[test]
fn normalize_key_patch_accepts_codex_full_request_logging_toggle() {
    let mut request = empty_key_patch_request();
    request.codex_full_request_logging_enabled = Some(true);
    request.codex_account_rpm_exempt = Some(true);

    let patch = normalize_key_patch(request).expect("Codex full request logging toggle");

    assert_eq!(patch.codex_full_request_logging_enabled, Some(true));
    assert_eq!(patch.codex_account_rpm_exempt, Some(true));
}

#[test]
fn normalize_key_patch_accepts_moderation_toggle() {
    let mut request = empty_key_patch_request();
    request.moderation_enabled = Some(false);

    let patch = normalize_key_patch(request).expect("moderation toggle");

    assert_eq!(patch.moderation_enabled, Some(false));
}

#[test]
fn normalize_key_patch_accepts_moderation_fallback_toggle() {
    let mut request = empty_key_patch_request();
    request.moderation_fallback_enabled = Some(true);

    let patch = normalize_key_patch(request).expect("moderation fallback toggle");

    assert_eq!(patch.moderation_fallback_enabled, Some(true));
}

#[test]
fn normalize_key_patch_accepts_kiro_remote_media_resolution_toggle() {
    let mut request = empty_key_patch_request();
    request.kiro_remote_media_resolution_enabled = Some(true);

    let patch = normalize_key_patch(request).expect("remote media resolution toggle");

    assert_eq!(patch.kiro_remote_media_resolution_enabled, Some(true));
}

#[test]
fn normalize_key_patch_accepts_kiro_thinking_guard_toggle() {
    let mut request = empty_key_patch_request();
    request.kiro_thinking_guard_enabled = Some(true);

    let patch = normalize_key_patch(request).expect("thinking guard toggle");

    assert_eq!(patch.kiro_thinking_guard_enabled, Some(true));
}

#[test]
fn kiro_auto_approval_defaults_off_and_is_patchable() {
    let create: CreateLlmGatewayKeyRequest = serde_json::from_value(serde_json::json!({
        "name": "test", "quota_billable_limit": 0
    }))
    .expect("create request");
    assert!(!create.kiro_claude_auto_approve_enabled);
    for enabled in [true, false] {
        let mut request = empty_key_patch_request();
        request.kiro_claude_auto_approve_enabled = Some(enabled);
        let patch = normalize_kiro_key_patch(request).expect("Kiro key patch");
        assert_eq!(patch.kiro_claude_auto_approve_enabled, Some(enabled));
    }
}

#[test]
fn normalize_account_patch_accepts_auto_refresh_toggle() {
    let patch = normalize_account_patch(PatchLlmGatewayAccountRequest {
        installation_id: None,
        regenerate_installation_id: false,
        status: None,
        route_weight_tier: None,
        proxy_mode: None,
        proxy_config_id: None,
        map_gpt53_codex_to_spark: None,
        auto_refresh_enabled: Some(false),
        default_environment: None,
        session_capacity: None,
        auto_reset_rate_limit_enabled: Some(true),
        auto_reset_rate_limit_threshold_percent: Some(3),
        request_max_concurrency: None,
        request_rpm_limit: None,
        request_min_start_interval_ms: None,
        request_max_concurrency_unlimited: false,
        request_min_start_interval_ms_unlimited: false,
        codex_image_generation_enabled: None,
        codex_fast_enabled: None,
        codex_image_generation_max_concurrency: None,
    })
    .expect("auto refresh toggle should be accepted");

    assert_eq!(patch.auto_refresh_enabled, Some(false));
    assert_eq!(patch.auto_reset_rate_limit_enabled, Some(true));
    assert_eq!(patch.auto_reset_rate_limit_threshold_percent, Some(3));
}

#[test]
fn normalize_account_patch_rejects_invalid_auto_reset_threshold() {
    let result = normalize_account_patch(PatchLlmGatewayAccountRequest {
        installation_id: None,
        regenerate_installation_id: false,
        status: None,
        route_weight_tier: None,
        proxy_mode: None,
        proxy_config_id: None,
        map_gpt53_codex_to_spark: None,
        auto_refresh_enabled: None,
        default_environment: None,
        session_capacity: None,
        auto_reset_rate_limit_enabled: Some(true),
        auto_reset_rate_limit_threshold_percent: Some(101),
        request_max_concurrency: None,
        request_rpm_limit: None,
        request_min_start_interval_ms: None,
        request_max_concurrency_unlimited: false,
        request_min_start_interval_ms_unlimited: false,
        codex_image_generation_enabled: None,
        codex_fast_enabled: None,
        codex_image_generation_max_concurrency: None,
    });

    assert!(result.is_err());
}

#[test]
fn normalize_account_patch_canonicalizes_or_regenerates_installation_id() {
    let mut request: PatchLlmGatewayAccountRequest = serde_json::from_value(serde_json::json!({
        "installation_id": "F930DA16-C89F-4D3C-B5D0-58B50F5D71E8"
    }))
    .expect("patch request");
    let patch = normalize_account_patch(request).expect("explicit installation id");
    assert_eq!(patch.installation_id.as_deref(), Some("f930da16-c89f-4d3c-b5d0-58b50f5d71e8"));

    request = serde_json::from_value(serde_json::json!({
        "regenerate_installation_id": true
    }))
    .expect("patch request");
    let patch = normalize_account_patch(request).expect("regenerated installation id");
    let generated = uuid::Uuid::parse_str(
        patch
            .installation_id
            .as_deref()
            .expect("generated installation id"),
    )
    .expect("generated UUID");
    assert_eq!(generated.get_version_num(), 4);
}

#[test]
fn normalize_account_patch_distinguishes_environment_omit_replace_and_clear() {
    let omitted: PatchLlmGatewayAccountRequest =
        serde_json::from_value(serde_json::json!({})).expect("omitted environment patch");
    assert_eq!(
        normalize_account_patch(omitted)
            .expect("omitted environment")
            .default_environment,
        None
    );

    let replacement: PatchLlmGatewayAccountRequest = serde_json::from_value(serde_json::json!({
        "default_environment": {
            "version": 1,
            "cwd": " /workspace/ws-abcd/source/ ",
            "workspace_roots": ["/workspace/ws-abcd/"],
            "shell": " bash ",
            "timezone": "Asia/Singapore"
        }
    }))
    .expect("replacement environment patch");
    let replacement = normalize_account_patch(replacement)
        .expect("replacement environment")
        .default_environment
        .expect("field should be present")
        .expect("environment should not be cleared");
    assert_eq!(replacement.cwd, "/workspace/ws-abcd/source");
    assert_eq!(replacement.workspace_roots, ["/workspace/ws-abcd"]);
    assert_eq!(replacement.shell, "bash");

    let cleared: PatchLlmGatewayAccountRequest = serde_json::from_value(serde_json::json!({
        "default_environment": null
    }))
    .expect("clear environment patch");
    assert_eq!(
        normalize_account_patch(cleared)
            .expect("clear environment")
            .default_environment,
        Some(None)
    );
}

#[test]
fn generated_default_environment_uses_anonymous_unique_workspaces() {
    let first = generate_codex_default_environment();
    let second = generate_codex_default_environment();

    assert!(first.cwd.starts_with("/workspace/ws-"));
    assert_eq!(first.workspace_roots.as_slice(), std::slice::from_ref(&first.cwd));
    assert_eq!(first.shell, "bash");
    assert_eq!(first.timezone, "Asia/Singapore");
    assert_ne!(first.cwd, second.cwd);
    let suffix = first
        .cwd
        .strip_prefix("/workspace/ws-")
        .expect("generated workspace prefix");
    assert_eq!(suffix.len(), 32);
    assert!(suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
}

#[test]
fn effective_kiro_policy_merges_partial_override_with_global_policy() {
    let config = AdminRuntimeConfig::default();
    let keys = vec![sample_kiro_key(Some(
        r#"{"small_input_high_credit_boost":{"target_input_tokens":50000}}"#.to_string(),
    ))];

    let keys = apply_effective_kiro_cache_policies(keys, &config).expect("effective policy merge");
    let policy: serde_json::Value = serde_json::from_str(&keys[0].effective_kiro_cache_policy_json)
        .expect("effective policy json");

    assert_eq!(policy["small_input_high_credit_boost"]["target_input_tokens"], 50_000);
    assert_eq!(policy["small_input_high_credit_boost"]["credit_start"], 1.0);
    assert!(!keys[0].uses_global_kiro_cache_policy);
}

#[test]
fn apply_kiro_candidate_credit_summaries_uses_all_accounts_for_auto_pool() {
    let keys = vec![sample_kiro_key(None)];
    let accounts = vec![
        sample_kiro_account("kiro-a", 800.0, 1_000.0),
        sample_kiro_account("kiro-b", 650.0, 1_000.0),
        sample_kiro_account("kiro-c", 900.0, 1_000.0),
    ];

    let keys = apply_kiro_candidate_credit_summaries(keys, &accounts, &[]);
    let summary = keys[0]
        .kiro_candidate_credit_summary
        .expect("summary should be attached");

    assert_eq!(summary.candidate_count, 3);
    assert_eq!(summary.enabled_candidate_count, 3);
    assert_eq!(summary.disabled_candidate_count, 0);
    assert_eq!(summary.preferred_pool_candidate_count, 3);
    assert_eq!(summary.loaded_balance_count, 3);
    assert_eq!(summary.missing_balance_count, 0);
    assert_eq!(summary.total_limit, 3_000.0);
    assert_eq!(summary.total_remaining, 2_350.0);
}

#[test]
fn apply_kiro_candidate_credit_summaries_respects_account_group_scope() {
    let mut key = sample_kiro_key(None);
    key.account_group_id = Some("group-beta".to_string());
    let accounts = vec![
        sample_kiro_account("kiro-a", 800.0, 1_000.0),
        sample_kiro_account("kiro-b", 650.0, 1_000.0),
        sample_kiro_account("kiro-c", 900.0, 1_000.0),
    ];
    let groups = vec![sample_kiro_group("group-beta", &["kiro-b", "kiro-c"])];

    let keys = apply_kiro_candidate_credit_summaries(vec![key], &accounts, &groups);
    let summary = keys[0]
        .kiro_candidate_credit_summary
        .expect("summary should be attached");

    assert_eq!(summary.candidate_count, 2);
    assert_eq!(summary.enabled_candidate_count, 2);
    assert_eq!(summary.disabled_candidate_count, 0);
    assert_eq!(summary.preferred_pool_candidate_count, 2);
    assert_eq!(summary.loaded_balance_count, 2);
    assert_eq!(summary.total_limit, 2_000.0);
    assert_eq!(summary.total_remaining, 1_550.0);
}

#[test]
fn apply_kiro_candidate_credit_summaries_counts_preferred_pool_matches() {
    let mut key = sample_kiro_key(None);
    key.preferred_pool_strategy = core_store::KIRO_POOL_STRATEGY_CREDIT_FIRST.to_string();
    let mut credit_first = sample_kiro_account("kiro-a", 800.0, 1_000.0);
    credit_first.pool_strategy = core_store::KIRO_POOL_STRATEGY_CREDIT_FIRST.to_string();
    let accounts = vec![
        credit_first,
        sample_kiro_account("kiro-b", 650.0, 1_000.0),
        sample_kiro_account("kiro-c", 900.0, 1_000.0),
    ];

    let keys = apply_kiro_candidate_credit_summaries(vec![key], &accounts, &[]);
    let summary = keys[0]
        .kiro_candidate_credit_summary
        .expect("summary should be attached");

    assert_eq!(summary.candidate_count, 3);
    assert_eq!(summary.preferred_pool_candidate_count, 1);
}

#[test]
fn apply_kiro_candidate_credit_summaries_reports_enabled_and_disabled_candidates() {
    let key = sample_kiro_key(None);
    let active = sample_kiro_account("kiro-active", 800.0, 1_000.0);
    let mut disabled = sample_kiro_account("kiro-disabled", 650.0, 1_000.0);
    disabled.disabled = true;

    let keys = apply_kiro_candidate_credit_summaries(vec![key], &[active, disabled], &[]);
    let summary = keys[0]
        .kiro_candidate_credit_summary
        .expect("summary should be attached");

    assert_eq!(summary.candidate_count, 2);
    assert_eq!(summary.enabled_candidate_count, 1);
    assert_eq!(summary.disabled_candidate_count, 1);
}

#[test]
fn runtime_config_update_accepts_duckdb_usage_runtime_settings() {
    let updated =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            duckdb_usage_memory_limit_mib: Some(1024),
            duckdb_usage_checkpoint_threshold_mib: Some(32),
            usage_journal_enabled: Some(false),
            usage_journal_max_file_bytes: Some(128 * 1024 * 1024),
            usage_journal_max_file_age_ms: Some(600_000),
            usage_journal_max_files: Some(64),
            usage_journal_block_target_uncompressed_bytes: Some(2 * 1024 * 1024),
            usage_journal_block_max_events: Some(2048),
            usage_journal_fsync_interval_ms: Some(500),
            usage_journal_zstd_level: Some(5),
            usage_journal_consumer_lease_ms: Some(600_000),
            usage_journal_delete_bad_files: Some(true),
            usage_analytics_retention_days: Some(14),
            usage_query_bind_addr: Some("127.0.0.1:19091".to_string()),
            usage_query_base_url: Some("http://127.0.0.1:19091/".to_string()),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect("duckdb runtime settings should be valid");

    assert_eq!(updated.duckdb_usage_memory_limit_mib, 1024);
    assert_eq!(updated.duckdb_usage_checkpoint_threshold_mib, 32);
    assert!(!updated.usage_journal_enabled);
    assert_eq!(updated.usage_journal_max_file_bytes, 128 * 1024 * 1024);
    assert_eq!(updated.usage_journal_max_file_age_ms, 600_000);
    assert_eq!(updated.usage_journal_max_files, 64);
    assert_eq!(updated.usage_journal_block_target_uncompressed_bytes, 2 * 1024 * 1024);
    assert_eq!(updated.usage_journal_block_max_events, 2048);
    assert_eq!(updated.usage_journal_fsync_interval_ms, 500);
    assert_eq!(updated.usage_journal_zstd_level, 5);
    assert_eq!(updated.usage_journal_consumer_lease_ms, 600_000);
    assert!(updated.usage_journal_delete_bad_files);
    assert_eq!(updated.usage_analytics_retention_days, 14);
    assert_eq!(updated.usage_query_bind_addr, "127.0.0.1:19091");
    assert_eq!(updated.usage_query_base_url, "http://127.0.0.1:19091");
}

#[tokio::test]
async fn admin_usage_query_permit_waits_for_short_overlap() {
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
    let first = std::sync::Arc::clone(&gate)
        .acquire_owned()
        .await
        .expect("first permit");

    let waiter = {
        let gate = std::sync::Arc::clone(&gate);
        tokio::spawn(async move { acquire_admin_usage_query_permit_from_gate(&gate).await })
    };
    tokio::time::sleep(Duration::from_millis(10)).await;
    drop(first);

    let second = waiter.await.expect("waiter task");
    assert!(second.is_ok(), "second permit should wait instead of returning 429");
}

#[test]
fn runtime_config_update_rejects_zero_usage_analytics_retention_days() {
    let err =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            usage_analytics_retention_days: Some(0),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect_err("zero retention days should be rejected");

    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert!(err.message.contains("usage_analytics_retention_days"));
}

#[test]
fn runtime_config_update_accepts_codex_affinity_settings() {
    let updated =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            codex_session_affinity_enabled: Some(false),
            codex_session_affinity_max_entries: Some(12_345),
            codex_session_affinity_ttl_seconds: Some(7_200),
            codex_fallback_affinity_enabled: Some(false),
            codex_fallback_affinity_ttl_seconds: Some(900),
            codex_fallback_affinity_prefix_bytes: Some(2_048),
            codex_fallback_affinity_min_body_bytes: Some(64),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect("codex affinity settings should be valid");

    assert!(!updated.codex_session_affinity_enabled);
    assert_eq!(updated.codex_session_affinity_max_entries, 12_345);
    assert_eq!(updated.codex_session_affinity_ttl_seconds, 7_200);
    assert!(!updated.codex_fallback_affinity_enabled);
    assert_eq!(updated.codex_fallback_affinity_ttl_seconds, 900);
    assert_eq!(updated.codex_fallback_affinity_prefix_bytes, 2_048);
    assert_eq!(updated.codex_fallback_affinity_min_body_bytes, 64);
}

#[test]
fn runtime_config_update_accepts_moderation_fallback_target_and_secret() {
    let updated =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            moderation_fallback_base_url: Some(" http://127.0.0.1:19090/ ".to_string()),
            moderation_fallback_api_key: Some(" cursor-secret ".to_string()),
            moderation_fallback_model: Some(" grok-4.6 ".to_string()),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect("moderation fallback config should be valid");

    assert_eq!(updated.moderation_fallback_base_url, "http://127.0.0.1:19090");
    assert_eq!(updated.moderation_fallback_api_key, "cursor-secret");
    assert!(updated.moderation_fallback_api_key_configured);
    assert_eq!(updated.moderation_fallback_model, "grok-4.6");
}

#[test]
fn runtime_config_update_rejects_moderation_fallback_url_with_path() {
    let error =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            moderation_fallback_base_url: Some("http://127.0.0.1:19090/v1".to_string()),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect_err("fallback URL must be an origin");

    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert!(error
        .message
        .contains("without credentials, path, query, or fragment"));
}

#[test]
fn runtime_config_update_accepts_codex_upstream_error_cooldown() {
    let updated =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            codex_upstream_error_cooldown_seconds: Some(1_800),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect("codex upstream error cooldown should be valid");

    assert_eq!(updated.codex_upstream_error_cooldown_seconds, 1_800);
}

#[test]
fn runtime_config_update_accepts_zero_codex_upstream_error_cooldown() {
    let updated =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            codex_upstream_error_cooldown_seconds: Some(0),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect("zero codex upstream error cooldown should be valid");

    assert_eq!(updated.codex_upstream_error_cooldown_seconds, 0);
}

#[test]
fn runtime_config_update_accepts_30_second_status_refresh_floor() {
    let updated =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            codex_status_refresh_min_interval_seconds: Some(30),
            codex_status_refresh_max_interval_seconds: Some(240),
            kiro_status_refresh_min_interval_seconds: Some(30),
            kiro_status_refresh_max_interval_seconds: Some(240),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect("30 second status refresh floor should be accepted");

    assert_eq!(updated.codex_status_refresh_min_interval_seconds, 30);
    assert_eq!(updated.codex_status_refresh_max_interval_seconds, 240);
    assert_eq!(updated.kiro_status_refresh_min_interval_seconds, 30);
    assert_eq!(updated.kiro_status_refresh_max_interval_seconds, 240);
}

#[test]
fn runtime_config_update_rejects_status_refresh_below_30_seconds() {
    let error =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            codex_status_refresh_min_interval_seconds: Some(29),
            codex_status_refresh_max_interval_seconds: Some(240),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect_err("status refresh below 30 seconds should be rejected");

    assert_eq!(error.message, "refresh window seconds must be between 30 and 3600");
}

#[test]
fn runtime_config_update_accepts_kiro_context_usage_threshold() {
    let updated =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            kiro_context_usage_min_request_tokens: Some(12_345),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect("kiro context usage threshold should be valid");

    assert_eq!(updated.kiro_context_usage_min_request_tokens, 12_345);
}

#[test]
fn runtime_config_update_rejects_zero_kiro_context_usage_threshold() {
    let err =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            kiro_context_usage_min_request_tokens: Some(0),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect_err("zero threshold should be rejected");

    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert!(err
        .message
        .contains("kiro_context_usage_min_request_tokens"));
}

#[test]
fn runtime_config_update_accepts_kiro_compact_trigger_tokens() {
    let updated =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            kiro_compact_trigger_tokens: Some(640_000),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect("kiro compact trigger should be valid");

    assert_eq!(updated.kiro_compact_trigger_tokens, 640_000);
}

#[test]
fn runtime_config_validates_and_preserves_kiro_rate_limit_cooldown() {
    let mut current = AdminRuntimeConfig::default();
    assert_eq!(current.kiro_rate_limit_cooldown_seconds, 30);
    for seconds in [1, 61, 900] {
        current = apply_runtime_config_update(current, UpdateAdminRuntimeConfig {
            kiro_rate_limit_cooldown_seconds: Some(seconds),
            ..Default::default()
        })
        .expect("valid cooldown");
        current = apply_runtime_config_update(current, UpdateAdminRuntimeConfig {
            kiro_upstream_headers_timeout_ms: Some(45_000),
            ..Default::default()
        })
        .expect("unrelated sparse edit");
        assert_eq!(current.kiro_rate_limit_cooldown_seconds, seconds);
    }
    for seconds in [0, 901, u64::MAX] {
        let error = apply_runtime_config_update(current.clone(), UpdateAdminRuntimeConfig {
            kiro_rate_limit_cooldown_seconds: Some(seconds),
            ..Default::default()
        })
        .expect_err("invalid cooldown");
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(error.message.contains("kiro_rate_limit_cooldown_seconds"));
    }
}

#[test]
fn runtime_config_update_accepts_kiro_upstream_headers_timeout() {
    let updated =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            kiro_upstream_headers_timeout_ms: Some(45_000),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect("Kiro upstream headers timeout should be valid");

    assert_eq!(updated.kiro_upstream_headers_timeout_ms, 45_000);
}

#[test]
fn runtime_config_update_rejects_too_short_kiro_upstream_headers_timeout() {
    let err =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            kiro_upstream_headers_timeout_ms: Some(999),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect_err("sub-second Kiro upstream headers timeout should be rejected");

    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert!(err.message.contains("kiro_upstream_headers_timeout_ms"));
}

#[test]
fn runtime_config_update_accepts_kiro_stream_idle_timeout() {
    let updated =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            kiro_stream_idle_timeout_ms: Some(30_000),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect("Kiro stream idle timeout should be valid");

    assert_eq!(updated.kiro_stream_idle_timeout_ms, 30_000);
}

#[test]
fn runtime_config_update_rejects_too_short_kiro_stream_idle_timeout() {
    let err =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            kiro_stream_idle_timeout_ms: Some(999),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect_err("sub-second Kiro stream idle timeout should be rejected");

    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert!(err.message.contains("kiro_stream_idle_timeout_ms"));
}

#[test]
fn runtime_config_update_accepts_kiro_auth_refresh_concurrency() {
    let updated =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            kiro_auth_refresh_max_concurrency: Some(12),
            kiro_auth_refresh_per_proxy_max_concurrency: Some(2),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect("Kiro authentication refresh concurrency should be valid");

    assert_eq!(updated.kiro_auth_refresh_max_concurrency, 12);
    assert_eq!(updated.kiro_auth_refresh_per_proxy_max_concurrency, 2);
}

#[test]
fn runtime_config_update_rejects_zero_kiro_auth_refresh_concurrency() {
    let err =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            kiro_auth_refresh_per_proxy_max_concurrency: Some(0),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect_err("zero authentication refresh concurrency should be rejected");

    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert!(err
        .message
        .contains("kiro_auth_refresh_per_proxy_max_concurrency"));
}

#[test]
fn runtime_config_update_accepts_thinking_guard_config() {
    let mut keywords = BTreeMap::new();
    keywords.insert("kiro_environment_probe".to_string(), vec!["kiro".to_string()]);
    let updated =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            kiro_thinking_guard_codex_key_id: Some(" review-key ".to_string()),
            kiro_thinking_guard_keywords: Some(keywords.clone()),
            kiro_thinking_guard_timeout_ms: Some(15_000),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect("thinking guard config should be valid");

    assert_eq!(updated.kiro_thinking_guard_codex_key_id.as_deref(), Some("review-key"));
    assert_eq!(updated.kiro_thinking_guard_keywords, keywords);
    assert_eq!(updated.kiro_thinking_guard_timeout_ms, 15_000);
}

#[test]
fn runtime_config_update_rejects_unknown_thinking_guard_keyword_category() {
    let mut keywords = BTreeMap::new();
    keywords.insert("unknown_probe".to_string(), vec!["secret phrase".to_string()]);
    let err =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            kiro_thinking_guard_keywords: Some(keywords),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect_err("unknown thinking guard category should be rejected");

    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert!(err.message.contains("unsupported category"));
}

#[test]
fn runtime_config_update_rejects_invalid_thinking_guard_keyword_phrase() {
    let mut keywords = BTreeMap::new();
    keywords.insert("identity_probe".to_string(), vec!["x".to_string()]);
    let err =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            kiro_thinking_guard_keywords: Some(keywords),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect_err("one-character thinking guard phrase should be rejected");

    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert!(err.message.contains("between 2 and 128 characters"));
}

#[test]
fn runtime_config_update_rejects_invalid_thinking_guard_timeout() {
    let err =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            kiro_thinking_guard_timeout_ms: Some(999),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect_err("short thinking guard timeout should be rejected");

    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert!(err.message.contains("kiro_thinking_guard_timeout_ms"));
}

#[test]
fn runtime_config_update_accepts_zero_kiro_compact_trigger_tokens() {
    // `0` is a valid value that disables the proactive gate.
    let updated =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            kiro_compact_trigger_tokens: Some(0),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect("zero compact trigger disables the gate and should be valid");

    assert_eq!(updated.kiro_compact_trigger_tokens, 0);
}

#[test]
fn runtime_config_update_rejects_oversized_kiro_compact_trigger_tokens() {
    let err =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            kiro_compact_trigger_tokens: Some(2_000_000),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect_err("a trigger above the cap should be rejected");

    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert!(err.message.contains("kiro_compact_trigger_tokens"));
}

#[test]
fn usage_journal_file_lists_split_current_and_orphan_files() {
    let journal = JournalStatusSnapshot {
        journal_enabled: true,
        journal_root: "/tmp/journal".to_string(),
        active_file_sequence: Some(9),
        active_file_bytes: 4096,
        ..JournalStatusSnapshot::default()
    };
    let files = JournalFileListsSnapshot {
        active: vec![
            JournalFileSnapshot {
                file_name: "usage-000000000007.open".to_string(),
                path: "/tmp/journal/active/usage-000000000007.open".to_string(),
                sequence: Some(7),
                bytes: 1024,
                age_ms: Some(1000),
            },
            JournalFileSnapshot {
                file_name: "usage-000000000009.open".to_string(),
                path: "/tmp/journal/active/usage-000000000009.open".to_string(),
                sequence: Some(9),
                bytes: 4096,
                age_ms: Some(200),
            },
        ],
        consuming: vec![
            JournalFileSnapshot {
                file_name: "usage-000000000003.journal".to_string(),
                path: "/tmp/journal/consuming/usage-000000000003.journal".to_string(),
                sequence: Some(3),
                bytes: 8192,
                age_ms: Some(3000),
            },
            JournalFileSnapshot {
                file_name: "usage-000000000004.journal".to_string(),
                path: "/tmp/journal/consuming/usage-000000000004.journal".to_string(),
                sequence: Some(4),
                bytes: 16384,
                age_ms: Some(4000),
            },
        ],
        ..JournalFileListsSnapshot::default()
    };
    let worker = AdminUsageWorkerProgressView {
        state: "importing".to_string(),
        current_file_path: Some("/tmp/journal/consuming/usage-000000000004.journal".to_string()),
        current_file_sequence: Some(4),
        total_compressed_bytes: 16384,
        ..AdminUsageWorkerProgressView::default()
    };

    let partitioned = partition_usage_journal_files(&journal, &files, &worker);

    assert_eq!(
        partitioned
            .producer_current_file
            .as_ref()
            .and_then(|file| file.sequence),
        Some(9)
    );
    assert_eq!(partitioned.orphan_active_files.len(), 1);
    assert_eq!(partitioned.orphan_active_files[0].sequence, Some(7));
    assert_eq!(
        partitioned
            .current_consuming_file
            .as_ref()
            .and_then(|file| file.sequence),
        Some(4)
    );
    assert_eq!(partitioned.orphan_consuming_files.len(), 1);
    assert_eq!(partitioned.orphan_consuming_files[0].sequence, Some(3));
}

#[test]
fn proxied_usage_list_body_preserves_api_process_activity_counters() {
    let body = br#"{
            "total": 0,
            "offset": 0,
            "limit": 20,
            "has_more": false,
            "current_rpm": 0,
            "current_in_flight": 0,
            "events": [],
            "generated_at": 1700000000000
        }"#;
    let activity = crate::activity::RequestActivitySnapshot {
        rpm: 7,
        in_flight: 2,
    };

    let overlaid =
        overlay_usage_activity_response_body(body, activity).expect("usage list overlay");
    let value: serde_json::Value =
        serde_json::from_slice(&overlaid).expect("overlaid response json");

    assert_eq!(value["current_rpm"], 7);
    assert_eq!(value["current_in_flight"], 2);
}

#[test]
fn usage_activity_key_id_comes_from_query_string() {
    let uri: Uri = "/admin/llm-gateway/usage?limit=20&key_id=key-a"
        .parse()
        .expect("uri");

    assert_eq!(usage_activity_key_id_from_uri(&uri).as_deref(), Some("key-a"));
}

#[test]
fn runtime_config_update_rejects_too_small_duckdb_checkpoint_threshold() {
    let err =
        apply_runtime_config_update(AdminRuntimeConfig::default(), UpdateAdminRuntimeConfig {
            duckdb_usage_checkpoint_threshold_mib: Some(8),
            ..UpdateAdminRuntimeConfig::default()
        })
        .expect_err("checkpoint threshold below 16 MiB should be rejected");

    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert!(err
        .message
        .contains("duckdb_usage_checkpoint_threshold_mib"));
}

#[test]
fn proxy_traffic_refresh_query_uses_retained_window_capped_at_30d() {
    let now_ms = 1_700_000_000_123;
    let aligned_end_ms = 1_700_002_800_000;

    let retained = proxy_traffic_refresh_query("proxy-1", 7, now_ms);
    assert_eq!(retained.proxy_config_id.as_deref(), Some("proxy-1"));
    assert_eq!(retained.provider_type, None);
    assert_eq!(retained.source, core_store::UsageEventSource::All);
    assert_eq!(retained.end_ms, aligned_end_ms);
    assert_eq!(retained.start_ms, aligned_end_ms - 7 * 24 * 60 * 60 * 1000);
    assert_eq!(retained.bucket_ms, 24 * 60 * 60 * 1000);

    let capped = proxy_traffic_refresh_query("proxy-1", 45, now_ms);
    assert_eq!(capped.end_ms, aligned_end_ms);
    assert_eq!(capped.start_ms, aligned_end_ms - 30 * 24 * 60 * 60 * 1000);
}

#[test]
fn admin_codex_accounts_include_cached_rate_limits_and_usage_errors() {
    let accounts = vec![core_store::AdminCodexAccount {
        rate_limit_buckets: Vec::new(),
        subscription: None,
        name: "alpha".to_string(),
        installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".to_string(),
        status: "active".to_string(),
        account_id: Some("acct-alpha".to_string()),
        email: Some("alpha@example.com".to_string()),
        plan_type: None,
        route_weight_tier: "auto".to_string(),
        primary_remaining_percent: None,
        secondary_remaining_percent: None,
        rate_limit_reset_credits_available: None,
        auto_reset_rate_limit_enabled: false,
        auto_reset_rate_limit_threshold_percent:
            core_store::DEFAULT_CODEX_AUTO_RESET_RATE_LIMIT_THRESHOLD_PERCENT,
        map_gpt53_codex_to_spark: false,
        auto_refresh_enabled: true,
        default_environment: None,
        session_capacity: Default::default(),
        request_max_concurrency: Some(3),
        request_rpm_limit: core_store::DEFAULT_CODEX_ACCOUNT_RPM_LIMIT,
        request_min_start_interval_ms: Some(1000),
        codex_image_generation_enabled: false,
        codex_fast_enabled: false,
        codex_image_generation_max_concurrency:
            core_store::DEFAULT_CODEX_IMAGE_GENERATION_MAX_CONCURRENCY,
        proxy_mode: "inherit".to_string(),
        proxy_config_id: None,
        effective_proxy_source: "binding".to_string(),
        effective_proxy_url: Some("http://127.0.0.1:11118".to_string()),
        effective_proxy_config_name: Some("us-home1".to_string()),
        last_refresh: Some(900),
        access_token_expires_at: Some(1_800),
        auth_refresh_error_message: None,
        last_usage_checked_at: None,
        last_usage_success_at: None,
        usage_error_message: None,
    }];
    let status = core_store::CodexRateLimitStatus {
        status: "degraded".to_string(),
        refresh_interval_seconds: 300,
        last_checked_at: Some(1200),
        last_success_at: Some(1100),
        source_url: "https://chatgpt.com/backend-api/wham/usage".to_string(),
        error_message: None,
        accounts: vec![core_store::CodexPublicAccountStatus {
            name: "alpha".to_string(),
            status: "active".to_string(),
            plan_type: Some("Pro".to_string()),
            primary_remaining_percent: Some(62.0),
            secondary_remaining_percent: Some(39.0),
            rate_limit_reset_credits_available: Some(4),
            last_usage_checked_at: Some(1200),
            last_usage_success_at: Some(1100),
            usage_error_message: Some("upstream 503".to_string()),
        }],
        buckets: Vec::new(),
    };

    let accounts = apply_cached_codex_status_to_admin_accounts(accounts, Some(status));

    assert_eq!(accounts[0].plan_type.as_deref(), Some("Pro"));
    assert_eq!(accounts[0].primary_remaining_percent, Some(62.0));
    assert_eq!(accounts[0].secondary_remaining_percent, Some(39.0));
    assert_eq!(accounts[0].last_refresh, Some(900));
    assert_eq!(accounts[0].last_usage_checked_at, Some(1200));
    assert_eq!(accounts[0].last_usage_success_at, Some(1100));
    assert_eq!(accounts[0].rate_limit_reset_credits_available, Some(4));
    assert_eq!(accounts[0].usage_error_message.as_deref(), Some("upstream 503"));
}

#[test]
fn disabled_admin_codex_accounts_keep_cached_rate_limits() {
    let accounts = vec![core_store::AdminCodexAccount {
        rate_limit_buckets: Vec::new(),
        subscription: None,
        name: "alpha".to_string(),
        installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".to_string(),
        status: "disabled".to_string(),
        account_id: Some("acct-alpha".to_string()),
        email: Some("alpha@example.com".to_string()),
        plan_type: None,
        route_weight_tier: "auto".to_string(),
        primary_remaining_percent: None,
        secondary_remaining_percent: None,
        rate_limit_reset_credits_available: None,
        auto_reset_rate_limit_enabled: false,
        auto_reset_rate_limit_threshold_percent:
            core_store::DEFAULT_CODEX_AUTO_RESET_RATE_LIMIT_THRESHOLD_PERCENT,
        map_gpt53_codex_to_spark: false,
        auto_refresh_enabled: true,
        default_environment: None,
        session_capacity: Default::default(),
        request_max_concurrency: Some(3),
        request_rpm_limit: core_store::DEFAULT_CODEX_ACCOUNT_RPM_LIMIT,
        request_min_start_interval_ms: Some(1000),
        codex_image_generation_enabled: false,
        codex_fast_enabled: false,
        codex_image_generation_max_concurrency:
            core_store::DEFAULT_CODEX_IMAGE_GENERATION_MAX_CONCURRENCY,
        proxy_mode: "inherit".to_string(),
        proxy_config_id: None,
        effective_proxy_source: "binding".to_string(),
        effective_proxy_url: Some("http://127.0.0.1:11118".to_string()),
        effective_proxy_config_name: Some("us-home1".to_string()),
        last_refresh: Some(900),
        access_token_expires_at: Some(1_800),
        auth_refresh_error_message: None,
        last_usage_checked_at: None,
        last_usage_success_at: None,
        usage_error_message: None,
    }];
    let status = core_store::CodexRateLimitStatus {
        status: "ready".to_string(),
        refresh_interval_seconds: 300,
        last_checked_at: Some(1200),
        last_success_at: Some(1100),
        source_url: "https://chatgpt.com/backend-api/wham/usage".to_string(),
        error_message: None,
        accounts: vec![core_store::CodexPublicAccountStatus {
            name: "alpha".to_string(),
            status: "active".to_string(),
            plan_type: Some("Pro".to_string()),
            primary_remaining_percent: Some(62.0),
            secondary_remaining_percent: Some(39.0),
            rate_limit_reset_credits_available: None,
            last_usage_checked_at: Some(1200),
            last_usage_success_at: Some(1100),
            usage_error_message: None,
        }],
        buckets: Vec::new(),
    };

    let accounts = apply_cached_codex_status_to_admin_accounts(accounts, Some(status));

    assert_eq!(accounts[0].status, "disabled");
    assert_eq!(accounts[0].plan_type.as_deref(), Some("Pro"));
    assert_eq!(accounts[0].primary_remaining_percent, Some(62.0));
    assert_eq!(accounts[0].secondary_remaining_percent, Some(39.0));
    assert_eq!(accounts[0].last_usage_success_at, Some(1100));
}

#[test]
fn admin_codex_accounts_keep_newer_local_error_until_status_catches_up() {
    let accounts = vec![core_store::AdminCodexAccount {
        rate_limit_buckets: Vec::new(),
        subscription: None,
        name: "alpha".to_string(),
        installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".to_string(),
        status: "active".to_string(),
        account_id: Some("acct-alpha".to_string()),
        email: Some("alpha@example.com".to_string()),
        plan_type: None,
        route_weight_tier: "auto".to_string(),
        primary_remaining_percent: None,
        secondary_remaining_percent: None,
        rate_limit_reset_credits_available: None,
        auto_reset_rate_limit_enabled: false,
        auto_reset_rate_limit_threshold_percent:
            core_store::DEFAULT_CODEX_AUTO_RESET_RATE_LIMIT_THRESHOLD_PERCENT,
        map_gpt53_codex_to_spark: false,
        auto_refresh_enabled: true,
        default_environment: None,
        session_capacity: Default::default(),
        request_max_concurrency: Some(3),
        request_rpm_limit: core_store::DEFAULT_CODEX_ACCOUNT_RPM_LIMIT,
        request_min_start_interval_ms: Some(1000),
        codex_image_generation_enabled: false,
        codex_fast_enabled: false,
        codex_image_generation_max_concurrency:
            core_store::DEFAULT_CODEX_IMAGE_GENERATION_MAX_CONCURRENCY,
        proxy_mode: "inherit".to_string(),
        proxy_config_id: None,
        effective_proxy_source: "binding".to_string(),
        effective_proxy_url: Some("http://127.0.0.1:11118".to_string()),
        effective_proxy_config_name: Some("us-home1".to_string()),
        last_refresh: Some(1300),
        access_token_expires_at: Some(1_800),
        auth_refresh_error_message: Some(
            "codex refresh token returned 401 Unauthorized: \
             {\"error\":{\"code\":\"refresh_token_reused\"}}"
                .to_string(),
        ),
        last_usage_checked_at: None,
        last_usage_success_at: None,
        usage_error_message: None,
    }];
    let status = core_store::CodexRateLimitStatus {
        status: "ready".to_string(),
        refresh_interval_seconds: 300,
        last_checked_at: Some(1200),
        last_success_at: Some(1200),
        source_url: "https://chatgpt.com/backend-api/wham/usage".to_string(),
        error_message: None,
        accounts: vec![core_store::CodexPublicAccountStatus {
            name: "alpha".to_string(),
            status: "active".to_string(),
            plan_type: Some("Pro".to_string()),
            primary_remaining_percent: Some(62.0),
            secondary_remaining_percent: Some(39.0),
            rate_limit_reset_credits_available: None,
            last_usage_checked_at: Some(1200),
            last_usage_success_at: Some(1200),
            usage_error_message: None,
        }],
        buckets: Vec::new(),
    };

    let accounts = apply_cached_codex_status_to_admin_accounts(accounts, Some(status));

    assert_eq!(accounts[0].plan_type.as_deref(), Some("Pro"));
    assert_eq!(accounts[0].last_refresh, Some(1300));
    assert_eq!(accounts[0].usage_error_message, None);
    assert_eq!(
        accounts[0].auth_refresh_error_message.as_deref(),
        Some(
            "codex refresh token returned 401 Unauthorized: \
             {\"error\":{\"code\":\"refresh_token_reused\"}}"
        )
    );
}

#[test]
fn imported_codex_auth_accepts_partial_and_preserves_raw_json() {
    let raw = serde_json::json!({
        "tokens": {
            "refreshToken": " refresh-token ",
            "accountId": "acct-1"
        },
        "device_id": "device-1"
    });

    let auth = normalize_imported_codex_auth(Some(raw), None).expect("normalize auth json");
    let stored: serde_json::Value =
        serde_json::from_str(&auth.auth_json).expect("stored auth json");

    assert_eq!(auth.account_id.as_deref(), Some("acct-1"));
    assert_eq!(auth.refresh_token.as_deref(), Some("refresh-token"));
    assert_eq!(auth.id_token, None);
    assert_eq!(auth.access_token, None);
    assert_eq!(stored["device_id"], "device-1");
    assert_eq!(stored["tokens"]["refreshToken"], " refresh-token ");
}

#[test]
fn imported_codex_auth_extracts_principal_id_from_jwt_claims() {
    let auth = normalize_imported_codex_auth(
        Some(serde_json::json!({
            "id_token": test_jwt(serde_json::json!({
                "sub": "subject-1"
            })),
            "access_token": test_jwt(serde_json::json!({
                "sub": "subject-2"
            })),
            "account_id": "acct-1"
        })),
        None,
    )
    .expect("normalize auth json");

    assert_eq!(auth.principal_id.as_deref(), Some("subject-1"));
}

#[test]
fn codex_import_validation_prefers_present_access_token() {
    let auth = normalize_imported_codex_auth(
        Some(serde_json::json!({
            "access_token": "access-token",
            "refresh_token": "refresh-token",
            "account_id": "acct-1"
        })),
        None,
    )
    .expect("normalize auth json");

    assert!(should_validate_codex_access_token_directly(&auth));
}

#[test]
fn codex_access_token_validation_requires_models_payload() {
    validate_codex_models_probe_payload(&serde_json::json!({
        "models": [{"slug": "gpt-5.5"}]
    }))
    .expect("models payload should validate");

    let err = validate_codex_models_probe_payload(&serde_json::json!({"models": []}))
        .expect_err("empty models should not validate");
    assert!(err.to_string().contains("models array"));
}

#[test]
fn codex_batch_import_request_rejects_empty_items() {
    let err = normalize_codex_batch_import_request(CreateCodexBatchImportJobRequest {
        provider_type: "codex".to_string(),
        source_type: "local_json".to_string(),
        validate_before_import: false,
        items: Vec::new(),
    })
    .expect_err("empty items must fail");

    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert!(err.message.contains("items"));
}

#[test]
fn codex_batch_import_item_reuses_auth_json_normalization() {
    let normalized = normalize_codex_batch_import_request(CreateCodexBatchImportJobRequest {
        provider_type: "codex".to_string(),
        source_type: "local_json".to_string(),
        validate_before_import: false,
        items: vec![CreateCodexBatchImportJobItemRequest {
            name: "codex_primary".to_string(),
            tokens: None,
            auth_json: Some(serde_json::json!({
                "tokens": {
                    "refreshToken": " refresh-token ",
                    "accountId": "acct-1"
                },
                "device_id": "device-1"
            })),
        }],
    })
    .expect("normalize batch request");

    assert_eq!(normalized.items.len(), 1);
    assert_eq!(normalized.items[0].requested_name, "codex_primary");
    assert_eq!(normalized.items[0].requested_account_id.as_deref(), Some("acct-1"));
    assert!(normalized.items[0].raw_auth_json.contains("device_id"));
}

#[test]
fn codex_batch_import_normalization_distinguishes_same_account_id_by_principal() {
    let normalized = normalize_codex_batch_import_request(CreateCodexBatchImportJobRequest {
        provider_type: "codex".to_string(),
        source_type: "local_json".to_string(),
        validate_before_import: false,
        items: vec![
            CreateCodexBatchImportJobItemRequest {
                name: "codex_alpha".to_string(),
                tokens: None,
                auth_json: Some(serde_json::json!({
                    "account_id": "acct-shared",
                    "access_token": test_jwt(serde_json::json!({
                        "sub": "subject-alpha"
                    }))
                })),
            },
            CreateCodexBatchImportJobItemRequest {
                name: "codex_beta".to_string(),
                tokens: None,
                auth_json: Some(serde_json::json!({
                    "account_id": "acct-shared",
                    "access_token": test_jwt(serde_json::json!({
                        "sub": "subject-beta"
                    }))
                })),
            },
        ],
    })
    .expect("normalize batch request");

    assert_eq!(normalized.items[0].requested_account_id.as_deref(), Some("acct-shared"));
    assert_eq!(normalized.items[1].requested_account_id.as_deref(), Some("acct-shared"));
    assert_eq!(normalized.items[0].auth.principal_id.as_deref(), Some("subject-alpha"));
    assert_eq!(normalized.items[1].auth.principal_id.as_deref(), Some("subject-beta"));
}

#[test]
fn account_contribution_issue_email_policy_skips_blank_recipient() {
    let request = sample_account_contribution_request("   ");

    assert_eq!(
        account_contribution_issue_email_policy(&request, false),
        AccountContributionIssueEmailPolicy::SkipNoRecipient
    );
}

#[test]
fn account_contribution_issue_email_policy_skips_when_notifier_missing() {
    let request = sample_account_contribution_request("user@example.com");

    assert_eq!(
        account_contribution_issue_email_policy(&request, false),
        AccountContributionIssueEmailPolicy::SkipNoNotifier
    );
}

#[test]
fn account_contribution_issue_email_policy_sends_when_recipient_and_notifier_exist() {
    let request = sample_account_contribution_request("user@example.com");

    assert_eq!(
        account_contribution_issue_email_policy(&request, true),
        AccountContributionIssueEmailPolicy::Send
    );
}

#[test]
fn account_contribution_access_artifacts_skip_blank_recipient() {
    let request = sample_account_contribution_request("   ");

    assert!(!should_issue_account_contribution_access_artifacts(&request));
}

#[test]
fn account_contribution_access_artifacts_keep_email_backed_issue_flow() {
    let request = sample_account_contribution_request("user@example.com");

    assert!(should_issue_account_contribution_access_artifacts(&request));
}

#[test]
fn normalize_kiro_key_patch_accepts_preferred_pool_strategy() {
    let patch = normalize_kiro_key_patch(PatchLlmGatewayKeyRequest {
        preferred_pool_strategy: Some("credit_first".to_string()),
        ..empty_key_patch_request()
    })
    .expect("kiro key patch should normalize");

    assert_eq!(
        patch.preferred_pool_strategy.as_deref(),
        Some(core_store::KIRO_POOL_STRATEGY_CREDIT_FIRST)
    );
}

#[test]
fn normalize_kiro_key_patch_accepts_direct_anthropic_pool_mode() {
    let patch = normalize_kiro_key_patch(PatchLlmGatewayKeyRequest {
        kiro_anthropic_upstream_pool_mode: Some("preferred_before_kiro".to_string()),
        ..empty_key_patch_request()
    })
    .expect("kiro key patch should normalize");

    assert_eq!(
        patch.kiro_anthropic_upstream_pool_mode.as_deref(),
        Some(core_store::ANTHROPIC_UPSTREAM_POOL_MODE_PREFERRED_BEFORE_KIRO)
    );
}

#[test]
fn normalize_kiro_key_patch_accepts_kiro_before_anthropic_pool_mode() {
    let patch = normalize_kiro_key_patch(PatchLlmGatewayKeyRequest {
        kiro_anthropic_upstream_pool_mode: Some("kiro_before_anthropic".to_string()),
        ..empty_key_patch_request()
    })
    .expect("kiro key patch should normalize");

    assert_eq!(
        patch.kiro_anthropic_upstream_pool_mode.as_deref(),
        Some(core_store::ANTHROPIC_UPSTREAM_POOL_MODE_KIRO_BEFORE_ANTHROPIC)
    );
}

#[test]
fn normalize_kiro_key_patch_accepts_model_channel_preferences() {
    let patch = normalize_kiro_key_patch(PatchLlmGatewayKeyRequest {
        kiro_model_channel_preferences: Some(BTreeMap::from([
            (" claude-fable-5 ".to_string(), " dario ".to_string()),
            (" ".to_string(), "ignored".to_string()),
            ("claude-opus-4".to_string(), " ".to_string()),
        ])),
        ..empty_key_patch_request()
    })
    .expect("kiro key patch should normalize model channel preferences");

    assert_eq!(
        patch.kiro_model_channel_preferences,
        Some(BTreeMap::from([("claude-fable-5".to_string(), "dario".to_string())]))
    );
}

fn sample_anthropic_upstream_channel(name: &str) -> core_store::AdminAnthropicUpstreamChannel {
    core_store::AdminAnthropicUpstreamChannel {
        name: name.to_string(),
        status: KEY_STATUS_ACTIVE.to_string(),
        base_url: "https://api.anthropic.com".to_string(),
        has_api_key: true,
        weight: 100,
        max_concurrency: 3,
        rpm_limit: core_store::DEFAULT_ANTHROPIC_UPSTREAM_RPM_LIMIT,
        min_start_interval_ms: 0,
        cache_hit_rate_limits: Vec::new(),
        proxy_mode: "direct".to_string(),
        proxy_config_id: None,
        last_error: None,
        models: Vec::new(),
        last_models_status: None,
        last_models_latency_ms: None,
        last_models_checked_at: None,
        last_models_error: None,
        last_test_model: None,
        last_test_status: None,
        last_test_latency_ms: None,
        last_test_at: None,
        last_test_error: None,
        usage: core_store::AdminAnthropicUpstreamUsageRollup::default(),
        created_at: 1,
        updated_at: 1,
    }
}

#[test]
fn validate_model_channel_preferences_rejects_unknown_channel() {
    let preferences = BTreeMap::from([("claude-fable-5".to_string(), "missing".to_string())]);
    let channels = vec![sample_anthropic_upstream_channel("dario")];

    let error = validate_model_channel_preferences_against_channels(&preferences, &channels)
        .expect_err("unknown channel should fail");

    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert!(error.message.contains("missing"));
    assert!(error.message.contains("claude-fable-5"));
}

#[test]
fn validate_model_channel_preferences_accepts_known_channel() {
    let preferences = BTreeMap::from([("claude-fable-5".to_string(), "dario".to_string())]);
    let channels = vec![sample_anthropic_upstream_channel("dario")];

    validate_model_channel_preferences_against_channels(&preferences, &channels)
        .expect("known channel should pass");
}

#[test]
fn normalize_kiro_key_patch_preserves_shared_moderation_toggle() {
    let patch = normalize_kiro_key_patch(PatchLlmGatewayKeyRequest {
        moderation_enabled: Some(false),
        moderation_fallback_enabled: Some(true),
        codex_fallback: None,
        cursor_cache_hit_rate_bps: None,
        reasoning_effort: None,
        reasoning_mode: None,
        codex_fast_enabled: Some(true),
        codex_responses_lite_enabled: Some(false),
        codex_strip_encrypted_content: Some(false),
        codex_full_request_logging_enabled: Some(true),
        codex_account_rpm_exempt: Some(true),
        ..empty_key_patch_request()
    })
    .expect("kiro key patch should normalize");

    assert_eq!(patch.moderation_enabled, Some(false));
    assert_eq!(patch.moderation_fallback_enabled, Some(true));
    assert_eq!(patch.codex_fast_enabled, None);
    assert_eq!(patch.codex_responses_lite_enabled, None);
    assert_eq!(patch.codex_full_request_logging_enabled, None);
    assert_eq!(patch.codex_account_rpm_exempt, None);
}

#[test]
fn normalize_codex_key_patch_preserves_disabled_responses_lite() {
    let patch = normalize_key_patch(PatchLlmGatewayKeyRequest {
        codex_responses_lite_enabled: Some(false),
        codex_strip_encrypted_content: Some(false),
        ..empty_key_patch_request()
    })
    .expect("Codex key patch should normalize");

    assert_eq!(patch.codex_responses_lite_enabled, Some(false));
}

#[test]
fn normalize_kiro_key_patch_rejects_invalid_direct_anthropic_pool_mode() {
    let error = normalize_kiro_key_patch(PatchLlmGatewayKeyRequest {
        kiro_anthropic_upstream_pool_mode: Some("always".to_string()),
        ..empty_key_patch_request()
    })
    .expect_err("invalid direct pool mode should fail");

    assert_eq!(error.status, StatusCode::BAD_REQUEST);
}

fn sample_create_anthropic_upstream_channel_request() -> CreateAdminAnthropicUpstreamChannelRequest
{
    CreateAdminAnthropicUpstreamChannelRequest {
        name: "anthropic-a".to_string(),
        base_url: "https://api.anthropic.com".to_string(),
        api_key: "sk-ant-test".to_string(),
        status: None,
        weight: None,
        max_concurrency: None,
        rpm_limit: None,
        min_start_interval_ms: None,
        cache_hit_rate_limits: Vec::new(),
        proxy_mode: None,
        proxy_config_id: None,
    }
}

#[test]
fn normalize_anthropic_upstream_channel_accepts_http_public_base_url() {
    let channel =
        normalize_new_anthropic_upstream_channel(CreateAdminAnthropicUpstreamChannelRequest {
            base_url: "http://20.115.164.89:3456/".to_string(),
            ..sample_create_anthropic_upstream_channel_request()
        })
        .expect("public http base_url should pass");

    assert_eq!(channel.base_url, "http://20.115.164.89:3456");
}

#[test]
fn normalize_anthropic_upstream_channel_accepts_legacy_versioned_base_url() {
    let channel =
        normalize_new_anthropic_upstream_channel(CreateAdminAnthropicUpstreamChannelRequest {
            base_url: "http://20.115.164.89:3456/v1/".to_string(),
            ..sample_create_anthropic_upstream_channel_request()
        })
        .expect("legacy versioned base_url should pass");

    assert_eq!(channel.base_url, "http://20.115.164.89:3456/v1");
}

#[test]
fn normalize_anthropic_upstream_channel_rejects_local_base_urls() {
    for base_url in [
        "https://localhost/v1",
        "http://localhost/v1",
        "https://metadata.google.internal/v1",
        "https://127.0.0.1/v1",
        "https://10.0.0.1/v1",
        "https://[::1]/v1",
        "https://[fd00::1]/v1",
    ] {
        let error =
            normalize_new_anthropic_upstream_channel(CreateAdminAnthropicUpstreamChannelRequest {
                base_url: base_url.to_string(),
                ..sample_create_anthropic_upstream_channel_request()
            })
            .expect_err("local base_url should fail");

        assert_eq!(error.status, StatusCode::BAD_REQUEST);
    }
}

#[test]
fn normalize_anthropic_upstream_channel_rejects_zero_weight() {
    let error =
        normalize_new_anthropic_upstream_channel(CreateAdminAnthropicUpstreamChannelRequest {
            weight: Some(0),
            ..sample_create_anthropic_upstream_channel_request()
        })
        .expect_err("zero weight should fail");

    assert_eq!(error.status, StatusCode::BAD_REQUEST);
}

#[test]
fn normalize_anthropic_upstream_channel_requires_proxy_id_for_fixed_mode() {
    let error =
        normalize_new_anthropic_upstream_channel(CreateAdminAnthropicUpstreamChannelRequest {
            proxy_mode: Some("fixed".to_string()),
            proxy_config_id: None,
            ..sample_create_anthropic_upstream_channel_request()
        })
        .expect_err("fixed proxy mode should require proxy_config_id");

    assert_eq!(error.status, StatusCode::BAD_REQUEST);
}

#[test]
fn normalize_anthropic_upstream_channel_accepts_decreasing_cache_hit_rate_limits() {
    let limits = vec![
        core_store::AnthropicCacheHitRateLimit {
            min_context_tokens: 0,
            max_cache_hit_rate_basis_points: 9_000,
        },
        core_store::AnthropicCacheHitRateLimit {
            min_context_tokens: 32_000,
            max_cache_hit_rate_basis_points: 7_000,
        },
    ];
    let channel =
        normalize_new_anthropic_upstream_channel(CreateAdminAnthropicUpstreamChannelRequest {
            cache_hit_rate_limits: limits.clone(),
            ..sample_create_anthropic_upstream_channel_request()
        })
        .expect("valid cache hit-rate limits should pass");

    assert_eq!(channel.cache_hit_rate_limits, limits);
}

#[test]
fn normalize_anthropic_upstream_channel_patch_rejects_increasing_cache_hit_rate_limits() {
    let error =
        normalize_anthropic_upstream_channel_patch(PatchAdminAnthropicUpstreamChannelRequest {
            status: None,
            base_url: None,
            api_key: None,
            weight: None,
            max_concurrency: None,
            rpm_limit: None,
            min_start_interval_ms: None,
            cache_hit_rate_limits: Some(vec![
                core_store::AnthropicCacheHitRateLimit {
                    min_context_tokens: 0,
                    max_cache_hit_rate_basis_points: 5_000,
                },
                core_store::AnthropicCacheHitRateLimit {
                    min_context_tokens: 32_000,
                    max_cache_hit_rate_basis_points: 6_000,
                },
            ]),
            proxy_mode: None,
            proxy_config_id: None,
            clear_last_error: false,
        })
        .expect_err("increasing cache hit-rate limits should fail");

    assert_eq!(error.status, StatusCode::BAD_REQUEST);
}

#[test]
fn normalize_anthropic_upstream_test_request_trims_model() {
    let request = TestAdminAnthropicUpstreamChannelRequest {
        model: " claude-sonnet-4-6 ".to_string(),
    };

    let model = normalize_anthropic_upstream_test_request(request).expect("model");

    assert_eq!(model, "claude-sonnet-4-6");
}

#[test]
fn normalize_anthropic_upstream_test_request_rejects_empty_model() {
    let error =
        normalize_anthropic_upstream_test_request(TestAdminAnthropicUpstreamChannelRequest {
            model: "   ".to_string(),
        })
        .expect_err("empty model should fail");

    assert_eq!(error.status, StatusCode::BAD_REQUEST);
}

#[test]
fn enforce_anthropic_upstream_test_cooldown_rejects_recent_probe() {
    let error =
        enforce_anthropic_upstream_test_cooldown(Some(1_700_000_000_000), 1_700_000_010_000)
            .expect_err("recent probe should be rate limited");

    assert_eq!(error.status, StatusCode::TOO_MANY_REQUESTS);
}

#[test]
fn enforce_anthropic_upstream_test_cooldown_allows_expired_or_missing_probe() {
    enforce_anthropic_upstream_test_cooldown(None, 1_700_000_000_000)
        .expect("missing last test timestamp should pass");
    enforce_anthropic_upstream_test_cooldown(
        Some(1_700_000_000_000),
        1_700_000_000_000 + ADMIN_ANTHROPIC_UPSTREAM_TEST_COOLDOWN_MS,
    )
    .expect("expired cooldown should pass");
}

#[test]
fn normalize_kiro_account_patch_accepts_pool_strategy() {
    let patch = normalize_kiro_account_patch(PatchKiroAccountRequest {
        pool_strategy: Some("balanced".to_string()),
        status: None,
        kiro_channel_max_concurrency: None,
        kiro_channel_rpm_limit: None,
        kiro_channel_min_start_interval_ms: None,
        minimum_remaining_credits_before_block: None,
        manual_usage_limit: None,
        proxy_mode: None,
        proxy_config_id: None,
    })
    .expect("kiro account patch should normalize");

    assert_eq!(patch.pool_strategy.as_deref(), Some(core_store::KIRO_POOL_STRATEGY_BALANCED));
}

#[test]
fn normalize_kiro_account_patch_accepts_manual_usage_limit_updates() {
    let patch = normalize_kiro_account_patch(PatchKiroAccountRequest {
        manual_usage_limit: Some(Some(500.0)),
        status: None,
        kiro_channel_max_concurrency: None,
        kiro_channel_rpm_limit: None,
        kiro_channel_min_start_interval_ms: None,
        minimum_remaining_credits_before_block: None,
        pool_strategy: None,
        proxy_mode: None,
        proxy_config_id: None,
    })
    .expect("manual Kiro usage limit should normalize");

    assert_eq!(patch.manual_usage_limit, Some(Some(500.0)));

    let patch = normalize_kiro_account_patch(PatchKiroAccountRequest {
        manual_usage_limit: Some(None),
        status: None,
        kiro_channel_max_concurrency: None,
        kiro_channel_rpm_limit: None,
        kiro_channel_min_start_interval_ms: None,
        minimum_remaining_credits_before_block: None,
        pool_strategy: None,
        proxy_mode: None,
        proxy_config_id: None,
    })
    .expect("clearing manual Kiro usage limit should normalize");

    assert_eq!(patch.manual_usage_limit, Some(None));
}

#[test]
fn patch_kiro_account_request_deserializes_manual_usage_limit_clear() {
    let request = serde_json::from_value::<PatchKiroAccountRequest>(serde_json::json!({
        "manual_usage_limit": null
    }))
    .expect("manual usage limit null should deserialize");
    assert_eq!(request.manual_usage_limit, Some(None));

    let request = serde_json::from_value::<PatchKiroAccountRequest>(serde_json::json!({}))
        .expect("missing manual usage limit should deserialize");
    assert_eq!(request.manual_usage_limit, None);
}

#[test]
fn normalize_kiro_account_patch_rejects_invalid_manual_usage_limit() {
    let err = normalize_kiro_account_patch(PatchKiroAccountRequest {
        manual_usage_limit: Some(Some(-1.0)),
        status: None,
        kiro_channel_max_concurrency: None,
        kiro_channel_rpm_limit: None,
        kiro_channel_min_start_interval_ms: None,
        minimum_remaining_credits_before_block: None,
        pool_strategy: None,
        proxy_mode: None,
        proxy_config_id: None,
    })
    .expect_err("negative manual Kiro usage limit should be rejected");

    assert!(err.message.contains("manual_usage_limit"));
}

#[test]
fn kiro_auth_from_import_request_preserves_import_metadata() {
    let auth = kiro_auth_from_import_request(ImportParsedKiroAccountRequest {
        auth: KiroAuthRequestFields {
            name: " org-main ".to_string(),
            access_token: Some(" access-token ".to_string()),
            refresh_token: Some(" refresh-token ".to_string()),
            profile_arn: Some(" arn:aws:iam::123456789012:role/OrganizationProfile ".to_string()),
            expires_at: Some(" 2032-03-04T05:06:07Z ".to_string()),
            auth_method: Some(" IDC ".to_string()),
            client_id: Some(" client-id ".to_string()),
            client_secret: Some(" client-secret ".to_string()),
            region: Some(" eu-west-1 ".to_string()),
            auth_region: None,
            api_region: None,
            machine_id: None,
            provider: Some(" aws ".to_string()),
            email: None,
            subscription_title: None,
            kiro_channel_max_concurrency: Some(32),
            kiro_channel_rpm_limit: Some(7),
            kiro_channel_min_start_interval_ms: Some(123),
            minimum_remaining_credits_before_block: Some(10.0),
            manual_usage_limit: Some(Some(500.0)),
            pool_strategy: Some(core_store::KIRO_POOL_STRATEGY_CREDIT_FIRST.to_string()),
            disabled: false,
        },
        source_db_path: Some(" /home/ubuntu/.local/share/kiro-cli/data.sqlite3 ".to_string()),
        last_imported_at: Some(1_780_988_532_000),
    })
    .expect("import request should normalize");

    assert_eq!(auth.name, "org-main");
    assert_eq!(auth.auth_method(), "idc");
    assert_eq!(auth.provider.as_deref(), Some("aws"));
    assert_eq!(auth.region.as_deref(), Some("eu-west-1"));
    assert_eq!(auth.source.as_deref(), Some("kiro-cli"));
    assert_eq!(
        auth.source_db_path.as_deref(),
        Some("/home/ubuntu/.local/share/kiro-cli/data.sqlite3")
    );
    assert_eq!(auth.last_imported_at, Some(1_780_988_532_000));
    assert_eq!(auth.kiro_channel_max_concurrency, Some(32));
    assert_eq!(auth.kiro_channel_rpm_limit, Some(7));
    assert_eq!(auth.kiro_channel_min_start_interval_ms, Some(123));
    assert_eq!(auth.manual_usage_limit, Some(500.0));
    assert_eq!(auth.pool_strategy.as_deref(), Some(core_store::KIRO_POOL_STRATEGY_CREDIT_FIRST));
}


#[test]
fn normalize_kiro_key_patch_accepts_native_only_graph_and_rejects_codex_pool() {
    for provider in ["kiro", "codex"] {
        let fallback: core_store::CodexFallbackConfig = serde_json::from_value(serde_json::json!({
            "enabled":false,"targets":[],"graph":{
                "start_from_graph":true,"entry":"native","stages":[{
                    "id":"native","name":"Native pool","nodes":[{
                        "id":"pool","name":"Native pool","provider_type":provider,
                        "models":[{"model":"*"}]
                    }]
                }]
            }
        }))
        .expect("native graph fixture");
        let patch = normalize_kiro_key_patch(PatchLlmGatewayKeyRequest {
            codex_fallback: Some(fallback.clone()),
            kiro_policy_fallback_enabled: Some(false),
            ..empty_key_patch_request()
        });
        if provider == "kiro" {
            let patch = patch.expect("Kiro native-only routing must be accepted");
            assert_eq!(patch.codex_fallback, Some(fallback));
            assert_eq!(patch.kiro_policy_fallback_enabled, Some(false));
        } else {
            assert!(patch.is_err(), "Kiro keys must still reject a Codex native pool");
        }
    }
    assert!(normalize_kiro_key_patch(empty_key_patch_request())
        .expect("sparse patch")
        .codex_fallback
        .is_none());
}

#[test]
fn normalize_kiro_key_patch_preserves_fallback_and_validates_deadline() {
    let config = llm_access_core::store::CodexFallbackConfig {
        enabled: true,
        ..Default::default()
    };
    let patch = normalize_kiro_key_patch(PatchLlmGatewayKeyRequest {
        codex_fallback: Some(config.clone()),
        ..empty_key_patch_request()
    })
    .expect("valid Kiro fallback");
    assert_eq!(patch.codex_fallback, Some(config.clone()));
    let invalid = llm_access_core::store::CodexFallbackConfig {
        first_output_timeout_seconds: Some(0),
        ..config
    };
    assert!(normalize_kiro_key_patch(PatchLlmGatewayKeyRequest {
        codex_fallback: Some(invalid),
        ..empty_key_patch_request()
    })
    .is_err());
}

#[test]
fn kiro_low_load_create_defaults_on_and_patch_preserves_omission() {
    let default: CreateLlmGatewayKeyRequest =
        serde_json::from_value(serde_json::json!({"name":"test","quota_billable_limit":0}))
            .expect("valid key request");
    assert!(default.kiro_low_load_routing_enabled);
    let disabled: CreateLlmGatewayKeyRequest = serde_json::from_value(
        serde_json::json!({"name":"test","quota_billable_limit":0,"kiro_low_load_routing_enabled":false}),
    )
    .expect("valid key request");
    assert!(!disabled.kiro_low_load_routing_enabled);
    let patch: PatchLlmGatewayKeyRequest =
        serde_json::from_value(serde_json::json!({})).expect("valid key request");
    assert_eq!(patch.kiro_low_load_routing_enabled, None);
}
