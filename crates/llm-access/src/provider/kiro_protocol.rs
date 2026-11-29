//! Kiro upstream/MCP header construction and messages-path normalization.


use llm_access_kiro::auth_file::KiroAuthRecord;

use super::KIRO_PROVIDER_AWS_SDK_VERSION;
use crate::{kiro_headers, kiro_refresh};

pub(super) fn runtime_headers(
    features: &super::kiro_capabilities::KiroRuntimeCapabilities,
    usage_meta: &super::ProviderUsageMetadata,
    request_body: &[u8],
) -> kiro_headers::KiroRuntimeHeaders {
    let headers = serde_json::from_str::<serde_json::Value>(&usage_meta.request_headers_json)
        .unwrap_or_default();
    let attribution = match headers
        .get("x-amzn-kiro-client-attribution")
        .and_then(serde_json::Value::as_str)
    {
        Some(value @ ("kiro-ide" | "kiro-cli" | "kiro-web")) => value,
        Some(_) => "unrecognized",
        None => "unspecified",
    };
    let task = serde_json::from_slice::<serde_json::Value>(request_body)
        .ok()
        .and_then(|body| body.pointer("/conversationState/agentTaskType").cloned());
    let spec = task.as_ref().and_then(serde_json::Value::as_str) == Some("spectask");
    kiro_headers::KiroRuntimeHeaders {
        invocation_id: uuid::Uuid::new_v4().to_string(),
        create_response: features.create_response_enabled,
        attempt: 1,
        max_attempts: 3,
        refactored_user_agent: features.user_agent_refactoring_enabled,
        client_attribution: attribution.to_string(),
        agent_mode: if spec { "spec" } else { "vibe" },
        mode_identifier: spec.then_some("spec"),
    }
}

pub fn normalized_kiro_messages_path(path: &str) -> Option<&'static str> {
    match path {
        "/cc/v1/messages" | "/api/kiro-gateway/cc/v1/messages" => Some("/cc/v1/messages"),
        "/v1/messages" | "/api/kiro-gateway/v1/messages" => Some("/v1/messages"),
        _ => None,
    }
}
pub fn add_kiro_upstream_headers(
    upstream: reqwest::RequestBuilder,
    upstream_url: &str,
    access_token: &str,
    auth_record: Option<&KiroAuthRecord>,
    runtime: &kiro_headers::KiroRuntimeHeaders,
) -> anyhow::Result<reqwest::RequestBuilder> {
    let auth = auth_record.ok_or_else(|| anyhow::anyhow!("invalid kiro auth record"))?;
    let host = kiro_refresh::upstream_host_header(upstream_url)?;
    let sdk_request = format!("attempt={}; max={}", runtime.attempt, runtime.max_attempts);
    let upstream =
        kiro_headers::add_kiro_headers(upstream, auth, kiro_headers::KiroHeaderConfig {
            upstream_host: &host,
            access_token,
            service: kiro_headers::KiroAwsService::Runtime,
            client_version: KIRO_PROVIDER_AWS_SDK_VERSION,
            sdk_request: &sdk_request,
            content_type: Some("application/json"),
            accept: Some(if runtime.create_response {
                "text/event-stream"
            } else {
                "application/vnd.amazon.eventstream"
            }),
            connection_close: false,
            agent_mode: Some(runtime.agent_mode),
            include_opt_out: true,
            runtime: Some(runtime),
        })?;
    if let Some(mode) = runtime.mode_identifier.filter(|_| !runtime.create_response) {
        return Ok(upstream.header("x-amzn-kiro-mode-identifier", mode));
    }
    Ok(upstream)
}
pub fn add_kiro_mcp_headers(
    mut upstream: reqwest::RequestBuilder,
    upstream_url: &str,
    profile_arn: Option<&str>,
    access_token: &str,
    auth_record: Option<&KiroAuthRecord>,
    runtime: &kiro_headers::KiroRuntimeHeaders,
) -> anyhow::Result<reqwest::RequestBuilder> {
    let auth = auth_record.ok_or_else(|| anyhow::anyhow!("invalid kiro auth record"))?;
    let host = kiro_refresh::upstream_host_header(upstream_url)?;
    let sdk_request = format!("attempt={}; max={}", runtime.attempt, runtime.max_attempts);
    upstream = kiro_headers::add_kiro_headers(upstream, auth, kiro_headers::KiroHeaderConfig {
        upstream_host: &host,
        access_token,
        service: kiro_headers::KiroAwsService::Runtime,
        client_version: KIRO_PROVIDER_AWS_SDK_VERSION,
        sdk_request: &sdk_request,
        content_type: Some("application/json"),
        accept: None,
        connection_close: false,
        agent_mode: None,
        include_opt_out: false,
        runtime: Some(runtime),
    })?;
    if let Some(profile_arn) = profile_arn.map(str::trim).filter(|value| !value.is_empty()) {
        upstream = upstream.header("x-amzn-kiro-profile-arn", profile_arn);
    }
    Ok(upstream)
}
pub fn add_kiro_feature_config_headers(
    upstream: reqwest::RequestBuilder,
    upstream_url: &str,
    profile_arn: Option<&str>,
    access_token: &str,
    auth_record: Option<&KiroAuthRecord>,
) -> anyhow::Result<reqwest::RequestBuilder> {
    let auth = auth_record.ok_or_else(|| anyhow::anyhow!("invalid kiro auth record"))?;
    let host = kiro_refresh::upstream_host_header(upstream_url)?;
    let mut upstream =
        kiro_headers::add_kiro_headers(upstream, auth, kiro_headers::KiroHeaderConfig {
            upstream_host: &host,
            access_token,
            service: kiro_headers::KiroAwsService::Runtime,
            client_version: KIRO_PROVIDER_AWS_SDK_VERSION,
            // The IDE creates this client with maxAttempts=1 and lets the
            // feature-config cache own its retry/backoff policy.
            sdk_request: "attempt=1; max=1",
            content_type: None,
            accept: Some("application/json"),
            connection_close: false,
            agent_mode: None,
            include_opt_out: false,
            runtime: None,
        })?;
    if let Some(profile_arn) = profile_arn.map(str::trim).filter(|value| !value.is_empty()) {
        upstream = upstream.header("x-amzn-kiro-profile-arn", profile_arn);
    }
    Ok(upstream)
}
pub fn add_kiro_control_plane_headers(
    upstream: reqwest::RequestBuilder,
    upstream_url: &str,
    access_token: &str,
    auth: &KiroAuthRecord,
    attempt: usize,
) -> anyhow::Result<reqwest::RequestBuilder> {
    let host = kiro_refresh::upstream_host_header(upstream_url)?;
    let sdk_request = format!("attempt={attempt}; max=3");
    kiro_headers::add_kiro_headers(upstream, auth, kiro_headers::KiroHeaderConfig {
        upstream_host: &host,
        access_token,
        service: kiro_headers::KiroAwsService::ControlPlane,
        client_version: "1.0.0",
        sdk_request: &sdk_request,
        content_type: None,
        accept: Some("application/json"),
        connection_close: false,
        agent_mode: None,
        include_opt_out: false,
        runtime: None,
    })
}
