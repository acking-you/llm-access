//! Codex model-catalog fetch/parse + OpenAI-models responses.

use std::{fmt, sync::Arc};

use axum::{
    body::Body,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use llm_access_codex::models::CodexModelCatalogUpdate;
use llm_access_core::store::{ProviderCodexRoute, ProviderRouteStore};
use serde_json::Value;

use super::{
    client::provider_client,
    codex_auth::{
        codex_user_agent, compute_codex_upstream_url, header_value, normalize_codex_client_version,
        resolve_codex_client_version,
    },
    util::now_seconds,
    CodexAuthSnapshot, DEFAULT_WIRE_ORIGINATOR,
};
use crate::{activity::RequestActivityTracker, codex_refresh};

/// Failed upstream Codex `/models` fetch, reported to clients as a bad gateway.
#[derive(Debug)]
struct CodexModelsFetchError(String);

impl CodexModelsFetchError {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for CodexModelsFetchError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for CodexModelsFetchError {}

impl IntoResponse for CodexModelsFetchError {
    fn into_response(self) -> Response {
        (StatusCode::BAD_GATEWAY, self.0).into_response()
    }
}

pub(crate) async fn codex_openai_models_response(
    route: ProviderCodexRoute,
    route_store: Arc<dyn ProviderRouteStore>,
    request_headers: &HeaderMap,
    query: &str,
    upstream_base: &str,
    default_codex_client_version: &str,
    request_activity: (&RequestActivityTracker, &str),
) -> Response {
    let (payload, etag) = match fetch_codex_models_payload(
        &route,
        route_store,
        request_headers,
        query,
        upstream_base,
        default_codex_client_version,
        Some(request_activity),
    )
    .await
    {
        Ok(value) => value,
        Err(error) => return error.into_response(),
    };
    let body = match serde_json::to_vec(
        &llm_access_codex::models::openai_models_response_value_from_catalog(
            &payload,
            route.map_gpt53_codex_to_spark,
            now_seconds(),
        ),
    ) {
        Ok(body) => body,
        Err(_) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, "failed to encode codex models response")
                .into_response()
        },
    };
    codex_models_json_response(
        body,
        "application/json",
        None,
        etag.as_deref(),
        "failed to build codex models response",
    )
}
pub(crate) async fn codex_public_model_catalog_response(
    route: ProviderCodexRoute,
    route_store: Arc<dyn ProviderRouteStore>,
    request_headers: &HeaderMap,
    query: &str,
    upstream_base: &str,
    default_codex_client_version: &str,
) -> Response {
    let (payload, etag) = match fetch_codex_models_payload(
        &route,
        route_store,
        request_headers,
        query,
        upstream_base,
        default_codex_client_version,
        None,
    )
    .await
    {
        Ok(value) => value,
        Err(error) => return error.into_response(),
    };
    let body = match serde_json::to_vec(&payload) {
        Ok(body) => body,
        Err(_) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, "failed to encode codex model catalog")
                .into_response()
        },
    };
    codex_models_json_response(
        body,
        "application/json; charset=utf-8",
        Some(r#"inline; filename="model_catalog.json""#),
        etag.as_deref(),
        "failed to build codex model catalog response",
    )
}
pub(crate) fn default_codex_public_model_catalog_response(client_version: &str) -> Response {
    let body = match llm_access_codex::models::default_public_model_catalog_json_for_client_version(
        client_version,
    ) {
        Ok(body) => body,
        Err(_) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, "failed to build model catalog")
                .into_response()
        },
    };
    codex_models_json_response(
        body,
        "application/json; charset=utf-8",
        Some(r#"inline; filename="model_catalog.json""#),
        None,
        "failed to build model catalog response",
    )
}
fn codex_models_json_response(
    body: Vec<u8>,
    content_type: &'static str,
    content_disposition: Option<&'static str>,
    etag: Option<&str>,
    build_error: &'static str,
) -> Response {
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CACHE_CONTROL, "no-store");
    if let Some(value) = content_disposition {
        builder = builder.header(header::CONTENT_DISPOSITION, value);
    }
    if let Some(value) = etag {
        builder = builder.header(header::ETAG, value);
    }
    builder
        .body(Body::from(body))
        .unwrap_or_else(|_| (StatusCode::INTERNAL_SERVER_ERROR, build_error).into_response())
}
async fn fetch_codex_models_payload(
    route: &ProviderCodexRoute,
    route_store: Arc<dyn ProviderRouteStore>,
    request_headers: &HeaderMap,
    query: &str,
    upstream_base: &str,
    default_codex_client_version: &str,
    request_activity: Option<(&RequestActivityTracker, &str)>,
) -> Result<(Value, Option<String>), CodexModelsFetchError> {
    let client_version = codex_models_client_version(query, default_codex_client_version);
    let (payload, etag) = fetch_upstream_codex_catalog(
        route,
        route_store,
        request_headers,
        upstream_base,
        &client_version,
        request_activity,
    )
    .await?;
    // Upstream tailors entries to the requested client version, so only a
    // catalog fetched at the server's own version feeds the shared registry.
    if client_version == resolve_codex_client_version(Some(default_codex_client_version)) {
        if let Err(error) = register_upstream_catalog(&payload, etag.as_deref()) {
            tracing::warn!(
                account = %route.account_name,
                error = %format!("{error:#}"),
                "upstream Codex model catalog was not registered"
            );
        }
    }
    let payload =
        llm_access_codex::models::normalize_public_model_catalog_value_for_client_version(
            payload,
            route.map_gpt53_codex_to_spark,
            &client_version,
        )
        .map_err(|_| CodexModelsFetchError::new("failed to normalize codex model catalog"))?;
    Ok((payload, etag))
}

/// Fetch one route's catalog at the server's client version and merge it into
/// the shared Codex model registry.
pub(crate) async fn refresh_codex_model_registry(
    route: &ProviderCodexRoute,
    route_store: Arc<dyn ProviderRouteStore>,
    upstream_base: &str,
    default_codex_client_version: &str,
) -> anyhow::Result<CodexModelCatalogUpdate> {
    let client_version = resolve_codex_client_version(Some(default_codex_client_version));
    let (payload, etag) = fetch_upstream_codex_catalog(
        route,
        route_store,
        &HeaderMap::new(),
        upstream_base,
        &client_version,
        None,
    )
    .await?;
    register_upstream_catalog(&payload, etag.as_deref())
}

fn register_upstream_catalog(
    payload: &Value,
    etag: Option<&str>,
) -> anyhow::Result<CodexModelCatalogUpdate> {
    let update = llm_access_codex::models::register_upstream_model_catalog(payload, etag)?;
    if !update.added.is_empty() || !update.updated.is_empty() {
        tracing::info!(
            added = ?update.added,
            updated = ?update.updated,
            "merged upstream Codex model catalog into the registry"
        );
    }
    Ok(update)
}

async fn fetch_upstream_codex_catalog(
    route: &ProviderCodexRoute,
    route_store: Arc<dyn ProviderRouteStore>,
    request_headers: &HeaderMap,
    upstream_base: &str,
    client_version: &str,
    request_activity: Option<(&RequestActivityTracker, &str)>,
) -> Result<(Value, Option<String>), CodexModelsFetchError> {
    let mut auth =
        match codex_refresh::ensure_context_for_route(route, route_store.as_ref(), false).await {
            Ok(ctx) => CodexAuthSnapshot {
                access_token: ctx.access_token,
                account_id: ctx.account_id,
                installation_id: route.installation_id.clone(),
                is_fedramp_account: ctx.is_fedramp_account,
            },
            Err(_) => return Err(CodexModelsFetchError::new("codex auth refresh failed")),
        };
    let upstream_url = llm_access_codex::models::append_client_version_query(
        &compute_codex_upstream_url(upstream_base, "/v1/models"),
        client_version,
    );
    let client = provider_client(route.proxy.as_ref())
        .map_err(|_| CodexModelsFetchError::new("codex proxy configuration failed"))?;
    let mut response = send_codex_models_request(
        &client,
        &upstream_url,
        request_headers,
        &auth,
        client_version,
        request_activity,
    )
    .await?;
    if matches!(response.status(), StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
        auth = match codex_refresh::ensure_context_for_route(route, route_store.as_ref(), true)
            .await
        {
            Ok(ctx) => CodexAuthSnapshot {
                access_token: ctx.access_token,
                account_id: ctx.account_id,
                installation_id: route.installation_id.clone(),
                is_fedramp_account: ctx.is_fedramp_account,
            },
            Err(_) => return Err(CodexModelsFetchError::new("codex auth refresh failed")),
        };
        response = send_codex_models_request(
            &client,
            &upstream_url,
            request_headers,
            &auth,
            client_version,
            request_activity,
        )
        .await?;
    }
    parse_codex_models_payload(response).await
}
fn codex_models_client_version(query: &str, default_codex_client_version: &str) -> String {
    let server_version = resolve_codex_client_version(Some(default_codex_client_version));
    let requested_version = query
        .trim_start_matches('?')
        .split('&')
        .filter_map(|part| part.split_once('='))
        .find_map(|(name, value)| {
            (name == "client_version")
                .then_some(value)
                .and_then(normalize_codex_client_version)
        })
        .unwrap_or_else(|| server_version.clone());
    if llm_access_codex::models::codex_client_version_meets_minimum(
        &server_version,
        &requested_version,
    ) {
        requested_version
    } else {
        server_version
    }
}
async fn send_codex_models_request(
    client: &reqwest::Client,
    upstream_url: &str,
    request_headers: &HeaderMap,
    auth: &CodexAuthSnapshot,
    client_version: &str,
    request_activity: Option<(&RequestActivityTracker, &str)>,
) -> Result<reqwest::Response, CodexModelsFetchError> {
    let mut request = client
        .get(upstream_url)
        .bearer_auth(&auth.access_token)
        .header(reqwest::header::ACCEPT, "application/json")
        .header(
            reqwest::header::USER_AGENT,
            header_value(request_headers, header::USER_AGENT.as_str())
                .unwrap_or_else(|| codex_user_agent(client_version)),
        )
        .header(
            reqwest::header::HeaderName::from_static("originator"),
            header_value(request_headers, "originator")
                .unwrap_or_else(|| DEFAULT_WIRE_ORIGINATOR.to_string()),
        )
        .header("version", client_version)
        .header("x-codex-installation-id", &auth.installation_id);
    if let Some(account_id) = auth.account_id.as_deref() {
        request = request.header("chatgpt-account-id", account_id);
    }
    if auth.is_fedramp_account {
        request = request.header("x-openai-fedramp", "true");
    }
    let request = request
        .build()
        .map_err(|_| CodexModelsFetchError::new("codex models upstream request failed"))?;
    if let Some((tracker, key_id)) = request_activity {
        tracker.record_upstream_start(key_id);
    }
    client
        .execute(request)
        .await
        .map_err(|_| CodexModelsFetchError::new("codex models upstream request failed"))
}
async fn parse_codex_models_payload(
    response: reqwest::Response,
) -> Result<(Value, Option<String>), CodexModelsFetchError> {
    let status = response.status();
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let etag = response
        .headers()
        .get(reqwest::header::ETAG)
        .and_then(|value| value.to_str().ok())
        .map(ToString::to_string);
    let body = response
        .bytes()
        .await
        .map_err(|_| CodexModelsFetchError::new("codex models upstream response read failed"))?;
    if !status.is_success() {
        return Err(CodexModelsFetchError::new(format!(
            "codex models upstream returned status={} body={}",
            status,
            summarize_body_hint(body.as_ref())
        )));
    }
    if content_type.contains("text/html") {
        return Err(CodexModelsFetchError::new(format!(
            "codex models upstream returned html body={}",
            summarize_body_hint(body.as_ref())
        )));
    }
    let value = serde_json::from_slice::<Value>(body.as_ref())
        .map_err(|_| CodexModelsFetchError::new("codex models upstream returned invalid json"))?;
    Ok((value, etag))
}
fn summarize_body_hint(body: &[u8]) -> String {
    let text = String::from_utf8_lossy(body);
    let trimmed = text.trim();
    if trimmed.is_empty() {
        "empty body".to_string()
    } else {
        trimmed.chars().take(200).collect()
    }
}
