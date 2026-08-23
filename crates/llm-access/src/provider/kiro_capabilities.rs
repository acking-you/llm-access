//! Kiro Runtime capability discovery from the current IDE control-plane API.

use std::{
    collections::HashMap,
    sync::{LazyLock, Mutex},
    time::{Duration, Instant},
};

use anyhow::{bail, Context};
use llm_access_core::store::{ProviderKiroRoute, ProviderRouteStore};
use llm_access_kiro::anthropic::{converter::EffortSchemaPath, types::MessagesRequest};
use serde::Deserialize;
use serde_json::Value;

#[cfg(test)]
use super::kiro_feature_config::clear_kiro_feature_config_cache_for_tests;
use super::{
    client::provider_client, kiro_feature_config::resolve_kiro_feature_config,
    kiro_protocol::add_kiro_control_plane_headers,
};
use crate::kiro_refresh;

const KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL_ENV: &str = "KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL";
const CAPABILITY_CACHE_TTL: Duration = Duration::from_secs(5 * 60);
const CAPABILITY_FAILURE_CACHE_TTL: Duration = Duration::from_secs(60);
const MAX_MODEL_PAGES: usize = 10;
const CONTROL_PLANE_MAX_ATTEMPTS: usize = 3;
const CONTROL_PLANE_RETRY_BASE_DELAY: Duration = Duration::from_millis(200);

#[derive(Debug, Clone)]
pub(super) struct KiroRuntimeCapabilities {
    pub system_prompt_field_enabled: bool,
    pub empty_response_retry_enabled: bool,
    pub truncated_response_retry_enabled: bool,
    pub stream_error_retry_enabled: bool,
    pub effort_schema_path: Option<EffortSchemaPath>,
    pub effort_levels: Vec<String>,
    pub default_effort_level: Option<String>,
}

impl KiroRuntimeCapabilities {
    pub(super) fn latest_defaults() -> Self {
        Self {
            // Kiro IDE 1.0.337 uses these values when featureConfiguration is
            // unavailable; account-scoped values override them at runtime.
            system_prompt_field_enabled: false,
            empty_response_retry_enabled: true,
            truncated_response_retry_enabled: true,
            stream_error_retry_enabled: true,
            effort_schema_path: None,
            effort_levels: Vec::new(),
            default_effort_level: None,
        }
    }

    pub(super) fn adaptive_effort(
        &self,
        request: &MessagesRequest,
        implicit_model_effort: Option<&str>,
    ) -> Result<Option<String>, String> {
        if request
            .thinking
            .as_ref()
            .is_none_or(|thinking| thinking.thinking_type != "adaptive")
            || self.effort_schema_path.is_none()
        {
            return Ok(None);
        }
        let request_effort = request
            .output_config
            .as_ref()
            .and_then(|config| config.effort.as_deref())
            .map(str::to_string);
        let effort = if let Some(preferred) = implicit_model_effort {
            if self.effort_levels.iter().any(|level| level == preferred) {
                preferred.to_string()
            } else {
                self.default_effort_level
                    .clone()
                    .or_else(|| self.effort_levels.first().cloned())
                    .ok_or_else(|| {
                        "Kiro model advertised an empty adaptive effort schema".to_string()
                    })?
            }
        } else {
            request_effort
                .or_else(|| self.default_effort_level.clone())
                .or_else(|| self.effort_levels.first().cloned())
                .ok_or_else(|| {
                    "Kiro model advertised an empty adaptive effort schema".to_string()
                })?
        };
        if !self.effort_levels.iter().any(|level| level == &effort) {
            return Err(format!(
                "adaptive effort `{effort}` is not supported by this Kiro model; allowed values: \
                 {}",
                self.effort_levels.join(", ")
            ));
        }
        Ok(Some(effort))
    }
}

#[derive(Clone)]
struct CachedCapabilities {
    value: Result<KiroRuntimeCapabilities, String>,
    resolved_at: Instant,
    successful: bool,
}

static CAPABILITY_CACHE: LazyLock<Mutex<HashMap<String, CachedCapabilities>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(test)]
pub(super) fn clear_kiro_runtime_capability_cache_for_tests() {
    CAPABILITY_CACHE
        .lock()
        .expect("Kiro capability cache lock")
        .clear();
    clear_kiro_feature_config_cache_for_tests();
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListAvailableModelsResponse {
    #[serde(default)]
    models: Vec<AvailableModel>,
    next_token: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AvailableModel {
    model_id: String,
    #[serde(default)]
    additional_model_request_fields_schema: Option<Value>,
}

pub(super) async fn resolve_kiro_runtime_capabilities(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
    model_id: &str,
) -> Result<KiroRuntimeCapabilities, String> {
    let cache_key = format!(
        "{}\0{}\0{}\0{}",
        route.routing_identity,
        route.api_region,
        route.profile_arn.as_deref().unwrap_or_default(),
        model_id
    );
    if let Some(value) = cached_capabilities(&cache_key) {
        return value;
    }

    let mut capabilities = resolve_kiro_runtime_features(route, route_store).await;
    let result = fetch_effort_schema_path(route, route_store, model_id).await;
    let result = match result {
        Ok(schema) => {
            if let Some(schema) = schema {
                capabilities.effort_schema_path = Some(schema.path);
                capabilities.effort_levels = schema.levels;
                capabilities.default_effort_level = schema.default_level;
            }
            Ok(capabilities)
        },
        Err(err) => {
            let error = format!("{err:#}");
            tracing::warn!(
                account = %route.account_name,
                model = %model_id,
                error = %error,
                "failed to resolve Kiro model capabilities"
            );
            Err(format!("failed to resolve Kiro model capabilities: {error}"))
        },
    };
    let successful = result.is_ok();
    if let Ok(mut cache) = CAPABILITY_CACHE.lock() {
        cache.insert(cache_key, CachedCapabilities {
            value: result.clone(),
            resolved_at: Instant::now(),
            successful,
        });
    }
    result
}

/// Resolves request-wide Runtime flags without requiring model capability
/// discovery. Kiro applies these flags to every conversation, while the model
/// schema endpoint is needed only for adaptive-effort requests.
pub(super) async fn resolve_kiro_runtime_features(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
) -> KiroRuntimeCapabilities {
    let mut capabilities = KiroRuntimeCapabilities::latest_defaults();
    let feature_config = resolve_kiro_feature_config(route, route_store).await;
    capabilities.system_prompt_field_enabled = feature_config
        .system_prompt_field_enabled
        .unwrap_or(capabilities.system_prompt_field_enabled);
    capabilities.empty_response_retry_enabled = feature_config
        .empty_response_retry_enabled
        .unwrap_or(capabilities.empty_response_retry_enabled);
    capabilities.truncated_response_retry_enabled = feature_config
        .truncated_response_retry_enabled
        .unwrap_or(capabilities.truncated_response_retry_enabled);
    capabilities.stream_error_retry_enabled = feature_config
        .stream_error_retry_enabled
        .unwrap_or(capabilities.stream_error_retry_enabled);
    capabilities
}

fn cached_capabilities(cache_key: &str) -> Option<Result<KiroRuntimeCapabilities, String>> {
    let mut cache = CAPABILITY_CACHE.lock().ok()?;
    let entry = cache.get(cache_key).cloned()?;
    let ttl = if entry.successful { CAPABILITY_CACHE_TTL } else { CAPABILITY_FAILURE_CACHE_TTL };
    if entry.resolved_at.elapsed() < ttl {
        return Some(entry.value);
    }
    cache.remove(cache_key);
    None
}

async fn fetch_effort_schema_path(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
    model_id: &str,
) -> anyhow::Result<Option<EffortCapability>> {
    if (std::env::var_os("KIRO_RUNTIME_UPSTREAM_BASE_URL").is_some()
        || std::env::var_os("KIRO_UPSTREAM_BASE_URL").is_some())
        && std::env::var_os(KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL_ENV).is_none()
    {
        return Ok(None);
    }
    let context = kiro_refresh::ensure_context_for_route(route, route_store, false).await?;
    let endpoint = control_plane_base_url(&route.api_region);
    let client =
        provider_client(route.proxy.as_ref()).context("build Kiro control-plane client")?;
    let mut next_token = None::<String>;
    for _ in 0..MAX_MODEL_PAGES {
        let mut query = vec![("origin", "AI_EDITOR".to_string())];
        if let Some(profile_arn) = route
            .profile_arn
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            query.push(("profileArn", profile_arn.to_string()));
        }
        if let Some(token) = next_token.as_deref() {
            query.push(("nextToken", token.to_string()));
        }
        let url = format!("{endpoint}/List-Available-Models");
        let response =
            send_list_available_models(&client, &url, &query, &context.access_token, &context.auth)
                .await?;
        let page = response
            .json::<ListAvailableModelsResponse>()
            .await
            .context("parse Kiro List-Available-Models")?;
        if let Some(model) = page.models.iter().find(|model| model.model_id == model_id) {
            return Ok(model
                .additional_model_request_fields_schema
                .as_ref()
                .and_then(effort_schema));
        }
        next_token = page.next_token;
        if next_token.is_none() {
            return Ok(None);
        }
    }
    bail!("Kiro List-Available-Models exceeded pagination cap")
}

async fn send_list_available_models(
    client: &reqwest::Client,
    url: &str,
    query: &[(&str, String)],
    access_token: &str,
    auth: &llm_access_kiro::auth_file::KiroAuthRecord,
) -> anyhow::Result<reqwest::Response> {
    for attempt in 1..=CONTROL_PLANE_MAX_ATTEMPTS {
        let request = add_kiro_control_plane_headers(
            client.get(url).query(query),
            url,
            access_token,
            auth,
            attempt,
        )?;
        match request.send().await {
            Ok(response) if response.status().is_success() => return Ok(response),
            Ok(response) => {
                let status = response.status();
                let retryable =
                    status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error();
                let body = response.text().await.unwrap_or_default();
                if !retryable || attempt == CONTROL_PLANE_MAX_ATTEMPTS {
                    bail!("Kiro List-Available-Models failed: {status} {body}");
                }
            },
            Err(err) if attempt == CONTROL_PLANE_MAX_ATTEMPTS => {
                return Err(err).context("request Kiro List-Available-Models");
            },
            Err(_) => {},
        }
        tokio::time::sleep(CONTROL_PLANE_RETRY_BASE_DELAY * attempt as u32).await;
    }
    unreachable!("control-plane attempt loop always returns on its final attempt")
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EffortCapability {
    path: EffortSchemaPath,
    levels: Vec<String>,
    default_level: Option<String>,
}

fn effort_schema(schema: &Value) -> Option<EffortCapability> {
    let parsed;
    let schema = if let Some(raw) = schema.as_str() {
        parsed = serde_json::from_str::<Value>(raw).ok()?;
        &parsed
    } else {
        schema
    };
    let properties = schema.get("properties")?;
    for (field, path) in [
        ("output_config", EffortSchemaPath::OutputConfig),
        ("reasoning", EffortSchemaPath::Reasoning),
    ] {
        let Some(effort) = properties.pointer(&format!("/{field}/properties/effort")) else {
            continue;
        };
        let Some(levels) = effort.get("enum").and_then(Value::as_array) else {
            continue;
        };
        let levels = levels
            .iter()
            .filter_map(Value::as_str)
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        if levels.is_empty() {
            continue;
        }
        let default_level = effort
            .get("default")
            .and_then(Value::as_str)
            .filter(|value| levels.iter().any(|level| level == value))
            .map(ToString::to_string);
        return Some(EffortCapability {
            path,
            levels,
            default_level,
        });
    }
    None
}

fn control_plane_base_url(region: &str) -> String {
    std::env::var(KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL_ENV)
        .ok()
        .map(|value| value.trim_end_matches('/').to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| default_control_plane_base_url(region))
}

fn default_control_plane_base_url(region: &str) -> String {
    format!("https://management.{region}.kiro.dev")
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::{
        default_control_plane_base_url, effort_schema, EffortCapability, EffortSchemaPath,
        KiroRuntimeCapabilities, MessagesRequest,
    };

    fn adaptive_request(effort: Option<&str>) -> MessagesRequest {
        let mut value = serde_json::json!({
            "model": "claude-opus-4-6-thinking",
            "max_tokens": 64,
            "messages": [{"role": "user", "content": "hello"}],
            "thinking": {"type": "adaptive"}
        });
        if let Some(effort) = effort {
            value["output_config"] = serde_json::json!({"effort": effort});
        }
        serde_json::from_value(value).expect("adaptive request")
    }

    #[test]
    fn default_control_plane_endpoint_matches_current_kiro_ide_override() {
        assert_eq!(
            default_control_plane_base_url("us-east-1"),
            "https://management.us-east-1.kiro.dev"
        );
    }

    #[test]
    fn detects_both_current_effort_schema_paths() {
        let output_config = serde_json::json!({
            "properties": {"output_config": {"properties": {"effort": {
                "enum": ["low", "high"],
                "default": "high"
            }}}}
        });
        assert_eq!(
            effort_schema(&output_config),
            Some(EffortCapability {
                path: EffortSchemaPath::OutputConfig,
                levels: vec!["low".to_string(), "high".to_string()],
                default_level: Some("high".to_string()),
            })
        );

        let reasoning = serde_json::json!({
            "properties": {"reasoning": {"properties": {"effort": {"enum": ["high"]}}}}
        });
        assert_eq!(
            effort_schema(&Value::String(reasoning.to_string())),
            Some(EffortCapability {
                path: EffortSchemaPath::Reasoning,
                levels: vec!["high".to_string()],
                default_level: None,
            })
        );
    }

    #[test]
    fn implicit_model_effort_negotiates_against_advertised_schema() {
        let capabilities = KiroRuntimeCapabilities {
            system_prompt_field_enabled: false,
            empty_response_retry_enabled: true,
            truncated_response_retry_enabled: true,
            stream_error_retry_enabled: true,
            effort_schema_path: Some(EffortSchemaPath::OutputConfig),
            effort_levels: vec![
                "low".to_string(),
                "medium".to_string(),
                "high".to_string(),
                "max".to_string(),
            ],
            default_effort_level: Some("high".to_string()),
        };
        let implicit = adaptive_request(Some("xhigh"));
        assert_eq!(
            capabilities
                .adaptive_effort(&implicit, Some("xhigh"))
                .expect("implicit default should negotiate")
                .as_deref(),
            Some("high")
        );
        assert!(capabilities
            .adaptive_effort(&implicit, None)
            .expect_err("explicit unsupported effort must be rejected")
            .contains("allowed values: low, medium, high, max"));

        let supported = adaptive_request(Some("max"));
        assert_eq!(
            capabilities
                .adaptive_effort(&supported, Some("max"))
                .expect("supported implicit preference should be preserved")
                .as_deref(),
            Some("max")
        );
    }
}
