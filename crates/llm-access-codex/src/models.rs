//! Pure Codex model-list and model-catalog normalization helpers.

use std::{
    collections::{BTreeSet, HashMap},
    sync::LazyLock,
};

use anyhow::{anyhow, Result};
use llm_access_core::store::DEFAULT_CODEX_CLIENT_VERSION;
use serde_json::{json, Value};

use crate::{
    instructions::codex_default_instructions, types::GatewayModelDescriptor, GPT53_CODEX_MODEL_ID,
    GPT53_CODEX_SPARK_MODEL_ID,
};

const GATEWAY_MODELS_OWNER: &str = "static-flow";
const DEFAULT_EFFECTIVE_CONTEXT_WINDOW_PERCENT: u64 = 95;
// Pinned from openai/codex main at
// 818f1cca8ccf8899f0f4d59336baebaccf358eed.
// Excludes unpublished daybreak models; Astra is listed for gateway discovery.
const BUNDLED_CODEX_MODELS_JSON: &str = include_str!("../codex_models.json");
static DEFAULT_PUBLIC_MODEL_CATALOG: LazyLock<Result<Value, String>> = LazyLock::new(|| {
    let catalog = serde_json::from_str(BUNDLED_CODEX_MODELS_JSON).map_err(|err| err.to_string())?;
    normalize_public_model_catalog_value(catalog, false).map_err(|err| err.to_string())
});
static CODEX_MODEL_TRANSPORT_PROFILES: LazyLock<
    Result<HashMap<String, CodexModelTransportProfile>, String>,
> = LazyLock::new(|| parse_bundled_transport_profiles().map_err(|err| err.to_string()));
const PERSONALITY_PLACEHOLDER: &str = "{{ personality }}";

/// Trusted request-transport capabilities parsed from the pinned Codex catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexModelTransportProfile {
    /// Canonical upstream model id.
    pub slug: String,
    /// Minimum Codex client version that may expose this model.
    pub minimal_client_version: String,
    /// Whether the model requires the Responses Lite wire contract.
    pub use_responses_lite: bool,
    /// Whether the model accepts durable reasoning-effort
    /// `configuration_update` input items. Missing catalog metadata keeps
    /// effort on the ordinary request parameter, matching Codex.
    pub supports_reasoning_effort_updates: bool,
    /// Whether original-resolution image inputs are accepted.
    pub supports_image_detail_original: bool,
    /// Whether the model advertises support for multiple top-level tool calls.
    /// This is capability metadata; the request's `parallel_tool_calls` value
    /// remains the caller's per-turn choice outside Responses Lite.
    pub supports_parallel_tool_calls: bool,
    /// Optional tool-mode restriction declared by the model.
    pub tool_mode: Option<String>,
    /// User-facing reasoning efforts accepted by this model.
    pub supported_reasoning_efforts: BTreeSet<String>,
    /// Full reasoning-level descriptors exposed to clients.
    pub supported_reasoning_levels: Vec<Value>,
    /// Model-default reasoning effort.
    pub default_reasoning_effort: Option<String>,
    /// Effort used on the wire for the local multi-agent `ultra` setting.
    pub multi_agent_reasoning_effort: Option<String>,
    /// Model-specific base instructions used by compatibility adapters.
    pub base_instructions: String,
    /// Whether `reasoning.summary` is accepted by the model.
    pub supports_reasoning_summary_parameter: bool,
    /// Effective context window declared by the pinned catalog.
    pub context_window: Option<u64>,
    /// Maximum context window declared by the pinned catalog.
    pub max_context_window: Option<u64>,
    /// Percentage of the context window available after protocol/output
    /// headroom.
    pub effective_context_window_percent: u64,
}

fn model_base_instructions(model: &Value) -> String {
    let Some(template) = model
        .pointer("/model_messages/instructions_template")
        .and_then(Value::as_str)
        .filter(|instructions| !instructions.trim().is_empty())
    else {
        return codex_default_instructions().to_string();
    };
    let Some(variables) = model.pointer("/model_messages/instructions_variables") else {
        return template.to_string();
    };
    let personality_default = variables
        .get("personality_default")
        .and_then(Value::as_str)
        .unwrap_or_default();
    template.replace(PERSONALITY_PLACEHOLDER, personality_default)
}

fn parse_bundled_transport_profiles() -> Result<HashMap<String, CodexModelTransportProfile>> {
    let value = serde_json::from_str::<Value>(BUNDLED_CODEX_MODELS_JSON)?;
    let models = value
        .get("models")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("bundled Codex catalog is missing a models array"))?;
    let mut profiles = HashMap::new();
    for model in models {
        let Some(slug) = model
            .get("slug")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|slug| !slug.is_empty())
        else {
            continue;
        };
        let supported_reasoning_levels = model
            .get("supported_reasoning_levels")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let supported_reasoning_efforts = supported_reasoning_levels
            .iter()
            .filter_map(|level| level.get("effort").and_then(Value::as_str))
            .map(str::trim)
            .filter(|effort| !effort.is_empty())
            .map(ToString::to_string)
            .collect::<BTreeSet<_>>();
        let profile = CodexModelTransportProfile {
            slug: slug.to_string(),
            minimal_client_version: model
                .get("minimal_client_version")
                .and_then(Value::as_str)
                .unwrap_or("0.0.0")
                .to_string(),
            use_responses_lite: model
                .get("use_responses_lite")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            supports_reasoning_effort_updates: model
                .get("supports_reasoning_effort_updates")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            supports_image_detail_original: model
                .get("supports_image_detail_original")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            supports_parallel_tool_calls: model
                .get("supports_parallel_tool_calls")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            tool_mode: model
                .get("tool_mode")
                .and_then(Value::as_str)
                .map(ToString::to_string),
            supported_reasoning_efforts,
            supported_reasoning_levels,
            default_reasoning_effort: model
                .get("default_reasoning_level")
                .and_then(Value::as_str)
                .map(ToString::to_string),
            base_instructions: model_base_instructions(model),
            multi_agent_reasoning_effort: model
                .get("multi_agent_reasoning_effort")
                .and_then(Value::as_str)
                .map(ToString::to_string),
            supports_reasoning_summary_parameter: model
                .get("supports_reasoning_summary_parameter")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            context_window: model.get("context_window").and_then(Value::as_u64),
            max_context_window: model.get("max_context_window").and_then(Value::as_u64),
            effective_context_window_percent: model
                .get("effective_context_window_percent")
                .and_then(Value::as_u64)
                .filter(|percent| (1..=100).contains(percent))
                .unwrap_or(DEFAULT_EFFECTIVE_CONTEXT_WINDOW_PERCENT),
        };
        if profiles.insert(slug.to_string(), profile).is_some() {
            return Err(anyhow!("bundled Codex catalog contains duplicate model `{slug}`"));
        }
    }
    if profiles.is_empty() {
        return Err(anyhow!("bundled Codex catalog contains no transport profiles"));
    }
    Ok(profiles)
}

/// Look up the trusted transport profile for one canonical model id.
pub fn codex_model_transport_profile(
    model: &str,
) -> Result<Option<&'static CodexModelTransportProfile>> {
    match &*CODEX_MODEL_TRANSPORT_PROFILES {
        Ok(profiles) => Ok(profiles.get(model)),
        Err(err) => Err(anyhow!(err.clone())),
    }
}

/// Owner label used on the OpenAI-compatible `/v1/models` response.
pub fn gateway_models_owner() -> &'static str {
    GATEWAY_MODELS_OWNER
}

/// Extract model ids from either ChatGPT-style or OpenAI-style model payloads.
pub fn extract_gateway_model_descriptors(
    value: &Value,
    owned_by: &'static str,
) -> Vec<GatewayModelDescriptor> {
    let mut items = BTreeSet::<GatewayModelDescriptor>::new();
    if let Some(models) = value.get("models").and_then(Value::as_array) {
        for item in models {
            if !catalog_model_is_api_visible(item) {
                continue;
            }
            let id = item
                .get("slug")
                .or_else(|| item.get("id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty());
            if let Some(id) = id {
                items.insert(GatewayModelDescriptor {
                    id: id.to_string(),
                    owned_by,
                });
            }
        }
    }
    if let Some(data) = value.get("data").and_then(Value::as_array) {
        for item in data {
            let id = item
                .get("id")
                .or_else(|| item.get("slug"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty());
            if let Some(id) = id {
                items.insert(GatewayModelDescriptor {
                    id: id.to_string(),
                    owned_by,
                });
            }
        }
    }
    items.into_iter().collect()
}

fn catalog_model_is_api_visible(item: &Value) -> bool {
    let supported_in_api = item
        .get("supported_in_api")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let visible = item
        .get("visibility")
        .and_then(Value::as_str)
        .map(str::trim)
        .is_none_or(|value| !value.eq_ignore_ascii_case("hide"));
    supported_in_api && visible
}

fn map_catalog_slug(slug: &str, map_gpt53_codex_to_spark: bool) -> (&str, bool) {
    if map_gpt53_codex_to_spark && slug == GPT53_CODEX_SPARK_MODEL_ID {
        (GPT53_CODEX_MODEL_ID, true)
    } else {
        (slug, false)
    }
}

/// Normalize the raw Codex model catalog exposed to clients.
pub fn normalize_public_model_catalog_value(
    mut value: Value,
    map_gpt53_codex_to_spark: bool,
) -> Result<Value> {
    let models = value
        .get_mut("models")
        .and_then(Value::as_array_mut)
        .ok_or_else(|| anyhow!("upstream models payload is missing a models array"))?;
    let mut seen = HashMap::<String, usize>::new();
    let mut chosen = Vec::<(bool, Value)>::new();

    for mut item in std::mem::take(models) {
        let raw_slug = item
            .get("slug")
            .or_else(|| item.get("id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToString::to_string);
        let Some(raw_slug) = raw_slug else {
            continue;
        };
        let (final_slug, was_alias) = map_catalog_slug(&raw_slug, map_gpt53_codex_to_spark);
        if let Some(object) = item.as_object_mut() {
            object.insert("slug".to_string(), Value::String(final_slug.to_string()));
            object.remove("base_instructions");
            if was_alias
                && object.get("display_name").and_then(Value::as_str) == Some(raw_slug.as_str())
            {
                object.insert("display_name".to_string(), Value::String(final_slug.to_string()));
            }
        }
        if let Some(index) = seen.get(final_slug).copied() {
            if chosen[index].0 && !was_alias {
                chosen[index] = (false, item);
            }
            continue;
        }
        seen.insert(final_slug.to_string(), chosen.len());
        chosen.push((was_alias, item));
    }

    if chosen.is_empty() {
        return Err(anyhow!("upstream model catalog contains no usable models"));
    }
    *models = chosen.into_iter().map(|(_, item)| item).collect();
    Ok(value)
}

fn numeric_version_parts(raw: &str) -> Option<Vec<u64>> {
    let core = raw
        .trim()
        .split_once('-')
        .map_or(raw.trim(), |(core, _)| core);
    let parts = core
        .split('.')
        .map(str::parse::<u64>)
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    (!parts.is_empty()).then_some(parts)
}

/// Compare normalized numeric Codex versions, ignoring pre-release suffixes.
pub fn codex_client_version_meets_minimum(client_version: &str, minimum: &str) -> bool {
    let (Some(mut client), Some(mut minimum)) =
        (numeric_version_parts(client_version), numeric_version_parts(minimum))
    else {
        return false;
    };
    let len = client.len().max(minimum.len());
    client.resize(len, 0);
    minimum.resize(len, 0);
    client >= minimum
}

/// Whether one trusted model profile is usable with the effective client
/// version.
pub fn codex_model_is_version_compatible(
    profile: &CodexModelTransportProfile,
    client_version: &str,
) -> bool {
    codex_client_version_meets_minimum(client_version, &profile.minimal_client_version)
}

fn apply_trusted_profile_to_catalog_item(item: &mut Value, profile: &CodexModelTransportProfile) {
    let Some(object) = item.as_object_mut() else {
        return;
    };
    object.insert(
        "minimal_client_version".to_string(),
        Value::String(profile.minimal_client_version.clone()),
    );
    object.insert("use_responses_lite".to_string(), Value::Bool(profile.use_responses_lite));
    object.insert(
        "supports_parallel_tool_calls".to_string(),
        Value::Bool(profile.supports_parallel_tool_calls),
    );
    match profile.tool_mode.as_deref() {
        Some(tool_mode) => {
            object.insert("tool_mode".to_string(), Value::String(tool_mode.to_string()));
        },
        None => {
            object.insert("tool_mode".to_string(), Value::Null);
        },
    }
    object.insert(
        "supported_reasoning_levels".to_string(),
        Value::Array(profile.supported_reasoning_levels.clone()),
    );
    if let Some(default) = profile.default_reasoning_effort.as_deref() {
        object.insert("default_reasoning_level".to_string(), Value::String(default.to_string()));
    }
    object.insert(
        "multi_agent_reasoning_effort".to_string(),
        profile
            .multi_agent_reasoning_effort
            .as_ref()
            .map_or(Value::Null, |effort| Value::String(effort.clone())),
    );
    object.insert(
        "supports_reasoning_summary_parameter".to_string(),
        Value::Bool(profile.supports_reasoning_summary_parameter),
    );
    if let Some(context_window) = profile.context_window {
        object.insert("context_window".to_string(), Value::from(context_window));
    }
    if let Some(max_context_window) = profile.max_context_window {
        object.insert("max_context_window".to_string(), Value::from(max_context_window));
    }
}

fn filter_catalog_for_client_version(mut value: Value, client_version: &str) -> Result<Value> {
    let profiles = match &*CODEX_MODEL_TRANSPORT_PROFILES {
        Ok(profiles) => profiles,
        Err(err) => return Err(anyhow!(err.clone())),
    };
    let models = value
        .get_mut("models")
        .and_then(Value::as_array_mut)
        .ok_or_else(|| anyhow!("upstream models payload is missing a models array"))?;
    models.retain_mut(|item| {
        let Some(slug) = item.get("slug").and_then(Value::as_str) else {
            return false;
        };
        let Some(profile) = profiles.get(slug) else {
            // Reserve is account-specific and has no bundled model profile.
            // Retain only an upstream advertisement, including its capabilities.
            return slug == "gpt-reserve"
                && item
                    .get("minimal_client_version")
                    .and_then(Value::as_str)
                    .is_none_or(|minimum| {
                        codex_client_version_meets_minimum(client_version, minimum)
                    });
        };
        if !codex_model_is_version_compatible(profile, client_version) {
            return false;
        }
        apply_trusted_profile_to_catalog_item(item, profile);
        true
    });
    if models.is_empty() {
        return Err(anyhow!(
            "Codex catalog contains no models for client version {client_version}"
        ));
    }
    Ok(value)
}

/// Normalize an account-specific catalog and restrict it to capabilities from
/// the pinned bundled catalog at the effective client version.
pub fn normalize_public_model_catalog_value_for_client_version(
    value: Value,
    map_gpt53_codex_to_spark: bool,
    client_version: &str,
) -> Result<Value> {
    let value = normalize_public_model_catalog_value(value, map_gpt53_codex_to_spark)?;
    filter_catalog_for_client_version(value, client_version)
}

/// Build the standalone service's default public model catalog.
pub fn default_public_model_catalog_value() -> Result<Value> {
    default_public_model_catalog_value_for_client_version(DEFAULT_CODEX_CLIENT_VERSION)
}

/// Build the standalone service's public catalog for one effective client
/// version.
pub fn default_public_model_catalog_value_for_client_version(
    client_version: &str,
) -> Result<Value> {
    match &*DEFAULT_PUBLIC_MODEL_CATALOG {
        Ok(value) => filter_catalog_for_client_version(value.clone(), client_version),
        Err(err) => Err(anyhow!(err.clone())),
    }
}

/// Encode the standalone service's default public model catalog as JSON.
pub fn default_public_model_catalog_json() -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(&default_public_model_catalog_value()?)?)
}

/// Encode the standalone service's public catalog for one client version.
pub fn default_public_model_catalog_json_for_client_version(
    client_version: &str,
) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(&default_public_model_catalog_value_for_client_version(client_version)?)?)
}

/// Build an OpenAI-compatible `/v1/models` payload from a Codex model catalog.
pub fn openai_models_response_value_from_catalog(
    catalog: &Value,
    map_gpt53_codex_to_spark: bool,
    created: i64,
) -> Value {
    let data = apply_model_aliases(
        extract_gateway_model_descriptors(catalog, gateway_models_owner()),
        map_gpt53_codex_to_spark,
    )
    .into_iter()
    .map(|item| {
        json!({
            "id": item.id,
            "object": "model",
            "created": created,
            "owned_by": item.owned_by,
        })
    })
    .collect::<Vec<_>>();
    json!({
        "object": "list",
        "data": data,
    })
}

/// Encode the standalone service's default OpenAI-compatible `/v1/models`
/// response as JSON.
pub fn default_openai_models_response_json(created: i64) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(&openai_models_response_value_from_catalog(
        &default_public_model_catalog_value()?,
        false,
        created,
    ))?)
}

#[cfg(test)]
fn parse_public_model_catalog_json(body: &[u8], map_gpt53_codex_to_spark: bool) -> Result<Value> {
    use anyhow::Context;

    let value = serde_json::from_slice::<Value>(body).context("failed to parse catalog json")?;
    normalize_public_model_catalog_value(value, map_gpt53_codex_to_spark)
}

/// Apply StaticFlow's public model aliasing to a model descriptor list.
pub fn apply_model_aliases(
    models: Vec<GatewayModelDescriptor>,
    map_gpt53_codex_to_spark: bool,
) -> Vec<GatewayModelDescriptor> {
    if !map_gpt53_codex_to_spark {
        return models;
    }

    models
        .into_iter()
        .map(|mut item| {
            if item.id == GPT53_CODEX_SPARK_MODEL_ID {
                item.id = GPT53_CODEX_MODEL_ID.to_string();
            }
            item
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Ensure model requests carry a Codex client_version query parameter.
pub fn append_client_version_query(url: &str, client_version: &str) -> String {
    if url.contains("client_version=") {
        return url.to_string();
    }
    let separator = if url.contains('?') { '&' } else { '?' };
    format!("{url}{separator}client_version={}", urlencoding::encode(client_version))
}

#[cfg(test)]
mod tests {
    #[test]
    fn reserve_catalog_requires_an_upstream_advertisement() {
        let catalog = serde_json::json!({"models":[{"slug":"gpt-reserve", "minimal_client_version":"0.153.4", "base_instructions":"account policy", "use_responses_lite":false}]});
        let normalized = super::filter_catalog_for_client_version(catalog.clone(), "0.153.4")
            .expect("valid protocol fixture");
        assert_eq!(normalized, catalog);
        assert!(super::filter_catalog_for_client_version(catalog, "0.152.0").is_err());
        let bundled = super::default_public_model_catalog_value_for_client_version("0.153.4")
            .expect("valid protocol fixture");
        assert!(!bundled["models"]
            .as_array()
            .expect("valid protocol fixture")
            .iter()
            .any(|model| model["slug"] == "gpt-reserve"));
    }
    use serde_json::json;

    use super::{
        append_client_version_query, codex_model_transport_profile, gateway_models_owner,
        normalize_public_model_catalog_value_for_client_version, parse_public_model_catalog_json,
        PERSONALITY_PLACEHOLDER,
    };
    #[test]
    fn codex_models_are_tagged_with_static_flow_owner() {
        assert_eq!(gateway_models_owner(), "static-flow");
    }

    #[test]
    fn append_client_version_query_url_encodes_value() {
        let url = append_client_version_query("https://example.com/v1/models", "0.124.0 beta");
        assert_eq!(url, "https://example.com/v1/models?client_version=0.124.0%20beta");
    }

    #[test]
    fn public_model_catalog_rewrites_alias_slug_and_dedupes() {
        let body = serde_json::to_vec(&json!({
            "models": [
                {
                    "slug": "gpt-5.3-codex-spark",
                    "display_name": "gpt-5.3-codex-spark",
                    "supported_in_api": false
                },
                {
                    "slug": "gpt-5.3-codex",
                    "display_name": "gpt-5.3-codex",
                    "supported_in_api": true
                },
                {
                    "slug": "gpt-5.5",
                    "display_name": "gpt-5.5",
                    "supported_in_api": true,
                    "base_instructions": "upstream instructions",
                    "supports_parallel_tool_calls": true,
                    "model_messages": {
                        "instructions_template": "upstream template",
                        "instructions_variables": null
                    }
                }
            ]
        }))
        .expect("serialize sample models payload");

        let value =
            parse_public_model_catalog_json(&body, true).expect("catalog json should parse");
        let models = value["models"]
            .as_array()
            .expect("models should stay an array");

        assert_eq!(models.len(), 2);
        assert_eq!(models[0]["slug"], "gpt-5.3-codex");
        assert_eq!(models[0]["display_name"], "gpt-5.3-codex");
        assert_eq!(models[0]["supported_in_api"], true);
        assert_eq!(models[1]["slug"], "gpt-5.5");
        assert!(models[1].get("base_instructions").is_none());
        assert_eq!(models[1]["supports_parallel_tool_calls"], true);
        assert_eq!(models[1]["model_messages"]["instructions_template"], "upstream template");
    }

    #[test]
    fn public_model_catalog_preserves_current_prompt_metadata() {
        let body = serde_json::to_vec(&json!({
            "models": [
                {
                    "slug": "gpt-5.5",
                    "display_name": "GPT-5.5",
                    "supported_in_api": true,
                    "base_instructions": "upstream model instructions",
                    "supports_parallel_tool_calls": true,
                    "model_messages": {
                        "instructions_template": "upstream template",
                        "instructions_variables": {
                            "personality_pragmatic": "pragmatic personality"
                        }
                    }
                }
            ]
        }))
        .expect("serialize sample models payload");

        let value =
            parse_public_model_catalog_json(&body, false).expect("catalog json should parse");
        let model = &value["models"][0];

        assert!(model.get("base_instructions").is_none());
        assert_eq!(model["supports_parallel_tool_calls"], true);
        assert_eq!(model["model_messages"]["instructions_template"], "upstream template");
        assert_eq!(
            model["model_messages"]["instructions_variables"]["personality_pragmatic"],
            "pragmatic personality"
        );
    }

    #[test]
    fn public_model_catalog_does_not_inject_legacy_instruction_fields() {
        let body = serde_json::to_vec(&json!({
            "models": [
                {
                    "slug": "gpt-5.5",
                    "display_name": "gpt-5.5",
                    "supported_in_api": true
                }
            ]
        }))
        .expect("serialize sample models payload");

        let value =
            parse_public_model_catalog_json(&body, false).expect("catalog json should parse");
        let encoded = serde_json::to_vec(&value).expect("catalog json should encode");
        let decoded: serde_json::Value =
            serde_json::from_slice(&encoded).expect("encoded catalog should decode");
        assert!(decoded["models"][0].get("base_instructions").is_none());
        assert!(decoded["models"][0]
            .get("supports_parallel_tool_calls")
            .is_none());
    }

    #[test]
    fn public_model_catalog_requires_models_array() {
        let body = serde_json::to_vec(&json!({
            "data": [
                { "id": "gpt-5.5" }
            ]
        }))
        .expect("serialize fallback list payload");

        let err = parse_public_model_catalog_json(&body, false)
            .expect_err("payload without models array should fail");

        assert!(err.to_string().contains("models array"));
    }

    #[test]
    fn default_public_model_catalog_matches_current_model_field_shape() {
        let value = super::default_public_model_catalog_value()
            .expect("default model catalog should build");
        let models = value["models"]
            .as_array()
            .expect("models should be an array");

        assert!(models
            .iter()
            .all(|item| item.get("model_messages").is_some()));
        assert!(models
            .iter()
            .all(|item| item.get("base_instructions").is_none()));
        assert!(models
            .iter()
            .all(|item| item["supports_parallel_tool_calls"] == true));
        assert!(models
            .iter()
            .all(|item| item["shell_type"] == "unified_exec"));
    }

    #[test]
    fn default_public_model_catalog_tracks_bundled_codex_models() {
        let value = super::default_public_model_catalog_value()
            .expect("default model catalog should build");
        let slugs = value["models"]
            .as_array()
            .expect("models should be an array")
            .iter()
            .filter_map(|item| item["slug"].as_str())
            .collect::<Vec<_>>();

        assert!(slugs.contains(&"gpt-5.5"));
        assert!(!slugs.contains(&"gpt-5.2"));
        assert!(!slugs.contains(&"gpt-5.4-mini"));
        assert!(slugs.contains(&"gpt-5.6-sol"));
        assert!(slugs.contains(&"gpt-5.6-terra"));
        assert!(slugs.contains(&"gpt-5.6-luna"));
        assert!(slugs.contains(&"gpt-6-astra"));
        assert!(!slugs.contains(&"gpt-5.3-codex"));
        assert!(!slugs.contains(&"gpt-5.5-mini"));

        for model in value["models"]
            .as_array()
            .expect("models should be an array")
        {
            let enables_usage_instructions =
                !matches!(model["slug"].as_str(), Some("codex-auto-review" | "gpt-6-astra"));
            assert_eq!(model["include_plugin_usage_instructions"], enables_usage_instructions);
            assert_eq!(model["include_apps_usage_instructions"], enables_usage_instructions);
        }
    }

    #[test]
    fn public_catalog_hides_luna_until_effective_client_0144() {
        let old = super::default_public_model_catalog_value_for_client_version("0.142.0")
            .expect("old-version catalog should build");
        let current = super::default_public_model_catalog_value_for_client_version("0.144.1")
            .expect("current-version catalog should build");
        let slugs = |value: &serde_json::Value| {
            value["models"]
                .as_array()
                .expect("models array")
                .iter()
                .filter_map(|item| item["slug"].as_str().map(ToString::to_string))
                .collect::<Vec<_>>()
        };

        assert!(!slugs(&old).contains(&"gpt-5.6-luna".to_string()));
        assert!(slugs(&current).contains(&"gpt-5.6-luna".to_string()));
    }

    #[test]
    fn live_catalog_cannot_grant_unpinned_models_or_transport_capabilities() {
        let catalog = json!({
            "models": [
                {
                    "slug": "gpt-5.6-luna",
                    "minimal_client_version": "0.0.1",
                    "use_responses_lite": false,
                    "supports_parallel_tool_calls": false,
                    "supported_in_api": true
                },
                {"slug": "gpt-unreviewed", "supported_in_api": true}
            ]
        });

        let value =
            normalize_public_model_catalog_value_for_client_version(catalog, false, "0.144.1")
                .expect("trusted catalog intersection should build");
        let models = value["models"].as_array().expect("models array");

        assert_eq!(models.len(), 1);
        assert_eq!(models[0]["slug"], "gpt-5.6-luna");
        assert_eq!(models[0]["minimal_client_version"], "0.144.0");
        assert_eq!(models[0]["use_responses_lite"], true);
        assert_eq!(models[0]["supports_parallel_tool_calls"], true);
    }

    #[test]
    fn bundled_lite_transport_profiles_match_current_codex_catalog() {
        for model in ["gpt-5.6-luna", "gpt-5.6-sol", "gpt-5.6-terra", "codex-auto-review"] {
            let profile = codex_model_transport_profile(model)
                .expect("profile catalog should parse")
                .expect("Lite model profile should exist");

            assert!(profile.use_responses_lite, "model={model}");
            assert!(profile.supports_parallel_tool_calls, "model={model}");
            assert_eq!(profile.tool_mode.as_deref(), Some("code_mode_only"));
            assert!(profile.supported_reasoning_efforts.contains("max"));
            assert!(profile.base_instructions.starts_with("You are Codex"));
            assert!(!profile.base_instructions.contains(PERSONALITY_PLACEHOLDER));
            assert_eq!(profile.effective_context_window_percent, 95);
            assert_eq!(profile.context_window, Some(272_000));
            assert_eq!(profile.max_context_window, Some(872_000));
        }
        for model in ["gpt-5.6-luna", "gpt-5.6-sol", "gpt-5.6-terra"] {
            let profile = codex_model_transport_profile(model)
                .expect("profile catalog should parse")
                .expect("5.6 model profile should exist");
            assert_eq!(profile.minimal_client_version, "0.144.0");
        }
    }

    #[test]
    fn bundled_standard_profile_renders_default_personality_variable() {
        let profile = codex_model_transport_profile("gpt-5.5")
            .expect("profile catalog should parse")
            .expect("standard model profile should exist");

        assert!(profile.base_instructions.starts_with("You are Codex"));
        assert!(!profile.base_instructions.contains(PERSONALITY_PLACEHOLDER));
    }

    #[test]
    fn openai_models_response_filters_hidden_and_unsupported_catalog_models() {
        let catalog = json!({
            "models": [
                { "slug": "gpt-visible", "supported_in_api": true },
                { "slug": "gpt-hidden", "visibility": "hide", "supported_in_api": true },
                { "slug": "gpt-unsupported", "supported_in_api": false }
            ]
        });

        let value = super::openai_models_response_value_from_catalog(&catalog, false, 123);
        let ids = value["data"]
            .as_array()
            .expect("data should be an array")
            .iter()
            .filter_map(|item| item["id"].as_str())
            .collect::<Vec<_>>();

        assert_eq!(ids, vec!["gpt-visible"]);
    }

    #[test]
    fn no_pinned_model_yet_accepts_durable_reasoning_effort_updates() {
        // Codex gates `configuration_update` reasoning items on this capability
        // and no upstream model advertises it yet, so every pinned profile must
        // read false. When a model does turn it on, this test fails on purpose:
        // the gateway then has to decide whether to keep forwarding durable
        // effort items for that model or defer to the request-level effort.
        let profiles = super::CODEX_MODEL_TRANSPORT_PROFILES
            .as_ref()
            .expect("pinned catalog parses");
        assert!(!profiles.is_empty());
        for (slug, profile) in profiles {
            assert!(
                !profile.supports_reasoning_effort_updates,
                "{slug} now advertises durable reasoning-effort updates"
            );
        }
    }

    #[test]
    fn default_openai_models_response_uses_staticflow_owner() {
        let body = super::default_openai_models_response_json(123)
            .expect("default models response should build");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        let data = value["data"].as_array().expect("data should be an array");

        assert_eq!(value["object"], "list");
        assert!(data.iter().any(|item| item["id"] == "gpt-5.5"
            && item["object"] == "model"
            && item["created"] == 123
            && item["owned_by"] == "static-flow"));
    }
}
