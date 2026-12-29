//! Kiro Runtime feature-configuration discovery.

use std::{
    collections::HashMap,
    sync::{LazyLock, Mutex},
    time::{Duration, Instant},
};

use anyhow::{bail, Context};
use llm_access_core::store::{ProviderKiroRoute, ProviderRouteStore};
use llm_access_kiro::{
    auth_file::DEFAULT_KIRO_VERSION,
    control_plane::{feature_query, FeatureConfiguration},
};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{client::provider_client, kiro_protocol::add_kiro_feature_config_headers};
use crate::kiro_refresh;

const KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL_ENV: &str = "KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL";
const FEATURE_CONFIG_TTL: Duration = Duration::from_secs(15 * 60);
const FEATURE_CONFIG_FAILURE_TTL: Duration = Duration::from_secs(60);
const FEATURE_CONFIG_TIMEOUT: Duration = Duration::from_secs(5);
const FEATURE_CONFIG_KEY_SALT: &str = "kiro-feature-config-key-salt-3e9b1d7a";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct KiroFeatureConfig {
    pub suspension: Option<super::kiro_suspension::Outcome>,
    pub create_response_enabled: Option<bool>,
    pub auxiliary_create_response_enabled: Option<bool>,
    pub stall_reasoning_retry_enabled: Option<bool>,
    pub stall_tool_continuation_enabled: Option<bool>,
    pub system_prompt_field_enabled: Option<bool>,
    pub empty_response_retry_enabled: Option<bool>,
    pub truncated_response_retry_enabled: Option<bool>,
    pub stream_error_retry_enabled: Option<bool>,
    pub stream_idle_watchdog_enabled: Option<bool>,
    pub auth_expiry_retry_enabled: Option<bool>,
    pub user_agent_refactoring_enabled: Option<bool>,
}

impl KiroFeatureConfig {
    fn from_values(values: &HashMap<String, Value>) -> Self {
        let create_response = |key| {
            values
                .get(&feature_config_wire_key(key))
                .and_then(Value::as_str)
                .map(|value| value == "create_response")
        };
        Self {
            suspension: None,
            create_response_enabled: create_response("create_response_api"),
            auxiliary_create_response_enabled: create_response("create_response_api_auxiliary"),
            stall_reasoning_retry_enabled: bool_value(values, "stall_reasoning_retry"),
            stall_tool_continuation_enabled: bool_value(values, "stall_tool_continuation"),
            system_prompt_field_enabled: bool_value(values, "system_field_injection"),
            empty_response_retry_enabled: bool_value(values, "empty_response_retry"),
            truncated_response_retry_enabled: bool_value(values, "truncated_response_retry"),
            stream_error_retry_enabled: bool_value(values, "stream_error_retry"),
            stream_idle_watchdog_enabled: bool_value(values, "stream_idle_watchdog"),
            auth_expiry_retry_enabled: bool_value(values, "auth_expiry_retry"),
            user_agent_refactoring_enabled: bool_value(values, "user_agent_refactoring_enabled"),
        }
    }
}

fn bool_value(values: &HashMap<String, Value>, key: &str) -> Option<bool> {
    values
        .get(&feature_config_wire_key(key))
        .and_then(Value::as_bool)
}

fn feature_config_wire_key(key: &str) -> String {
    format!("{:x}", Sha256::digest(format!("{FEATURE_CONFIG_KEY_SALT}{key}")))
}

#[derive(Clone)]
struct CachedFeatureConfig {
    value: KiroFeatureConfig,
    refresh_after: Instant,
}

static FEATURE_CONFIG_CACHE: LazyLock<Mutex<HashMap<String, CachedFeatureConfig>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(test)]
pub(super) fn clear_kiro_feature_config_cache_for_tests() {
    FEATURE_CONFIG_CACHE
        .lock()
        .expect("Kiro feature config cache lock")
        .clear();
}

pub(super) async fn resolve_kiro_feature_config(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
) -> KiroFeatureConfig {
    if should_skip_feature_config_for_override() {
        return KiroFeatureConfig::default();
    }
    let cache_key = format!(
        "{}\0{}\0{}",
        route.routing_identity,
        route.api_region,
        route.profile_arn.as_deref().unwrap_or_default()
    );
    let stale = {
        let cache = FEATURE_CONFIG_CACHE
            .lock()
            .expect("Kiro feature config cache lock");
        if let Some(entry) = cache.get(&cache_key) {
            if Instant::now() < entry.refresh_after {
                return entry.value;
            }
            Some(entry.value)
        } else {
            None
        }
    };

    match fetch_kiro_feature_config(route, route_store).await {
        Ok(value) => {
            if value.suspension.is_none() { cache_feature_config(cache_key, value, FEATURE_CONFIG_TTL); }
            value
        },
        Err(err) => {
            let value = stale.unwrap_or_default();
            tracing::warn!(
                account = %route.account_name,
                error = %format!("{err:#}"),
                kept_last_known_good = stale.is_some(),
                "failed to resolve Kiro Runtime feature configuration"
            );
            cache_feature_config(cache_key, value, FEATURE_CONFIG_FAILURE_TTL);
            value
        },
    }
}

fn cache_feature_config(key: String, value: KiroFeatureConfig, ttl: Duration) {
    FEATURE_CONFIG_CACHE
        .lock()
        .expect("Kiro feature config cache lock")
        .insert(key, CachedFeatureConfig {
            value,
            refresh_after: Instant::now() + ttl,
        });
}

fn should_skip_feature_config_for_override() -> bool {
    (std::env::var_os("KIRO_RUNTIME_UPSTREAM_BASE_URL").is_some()
        || std::env::var_os("KIRO_UPSTREAM_BASE_URL").is_some())
        && std::env::var_os(KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL_ENV).is_none()
}

async fn fetch_kiro_feature_config(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
) -> anyhow::Result<KiroFeatureConfig> {
    let context = kiro_refresh::ensure_context_for_route(route, route_store, false).await?;
    let endpoint = std::env::var(KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL_ENV).unwrap_or_else(|_| {
        kiro_refresh::runtime_upstream_base_url(context.auth.effective_api_region())
    });
    let url = format!("{}/featureConfiguration", endpoint.trim_end_matches('/'));
    let client = provider_client(route.proxy.as_ref()).context("build Kiro Runtime client")?;
    let request = client
        .get(&url)
        .query(&feature_query(DEFAULT_KIRO_VERSION,&[]))
        .timeout(FEATURE_CONFIG_TIMEOUT);
    let response = add_kiro_feature_config_headers(
        request,
        &url,
        context.auth.profile_arn.as_deref(),
        &context.access_token,
        Some(&context.auth),
    )?
    .send()
    .await
    .context("request Kiro featureConfiguration")?;
    let status = response.status();
    if !status.is_success() {
        if matches!(status,reqwest::StatusCode::FORBIDDEN | reqwest::StatusCode::UNAUTHORIZED) {
            let bytes = response.bytes().await?;
            if super::kiro_suspension::detected(status,&bytes) {
                let outcome = super::kiro_suspension::disable(route,route_store,Some(&context.access_token)).await;
                return Ok(KiroFeatureConfig { suspension: Some(outcome), ..Default::default() });
            }
        }
        bail!("Kiro featureConfiguration failed: {status}");
    }
    let response = response
        .json::<FeatureConfiguration>()
        .await
        .context("parse Kiro featureConfiguration")?;
    Ok(KiroFeatureConfig::from_values(&response.configuration))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use serde_json::json;

    use super::{feature_config_wire_key, KiroFeatureConfig};

    #[test]
    fn feature_config_reads_only_boolean_protocol_values() {
        let values = HashMap::from([
            (feature_config_wire_key("system_field_injection"), json!(true)),
            (feature_config_wire_key("empty_response_retry"), json!(false)),
            (feature_config_wire_key("truncated_response_retry"), json!("true")),
            (feature_config_wire_key("stream_error_retry"), json!(true)),
            ("stream_error_retry".to_string(), json!(false)),
        ]);

        assert_eq!(KiroFeatureConfig::from_values(&values), KiroFeatureConfig {
            system_prompt_field_enabled: Some(true),
            empty_response_retry_enabled: Some(false),
            truncated_response_retry_enabled: None,
            stream_error_retry_enabled: Some(true),
            ..KiroFeatureConfig::default()
        });
    }
}

#[cfg(test)]
mod stable_tests {
    use super::*;
    #[test]
    fn responses_requires_exact_remote_mode_not_boolean_or_unknown_string() {
        for (value, expected) in [
            (serde_json::json!("create_response"), Some(true)),
            (serde_json::json!("disabled"), Some(false)),
            (serde_json::json!(true), None),
            (serde_json::json!("enabled"), Some(false)),
        ] {
            let config = KiroFeatureConfig::from_values(&HashMap::from([(
                feature_config_wire_key("create_response_api"),
                value,
            )]));
            assert_eq!(config.create_response_enabled, expected);
        }
        assert_eq!(KiroFeatureConfig::default().create_response_enabled, None);
    }
}
