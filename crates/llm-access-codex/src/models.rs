//! Codex model registry and model-catalog normalization helpers.
//!
//! The registry is seeded from the bundled catalog and overlaid with the
//! catalog an operator last synced from the upstream Codex `/models`
//! endpoint, so newly published models become routable without editing the
//! bundled file.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{Arc, LazyLock, PoisonError, RwLock},
};

use anyhow::{anyhow, Result};
use llm_access_core::store::DEFAULT_CODEX_CLIENT_VERSION;
use serde::Serialize;
use serde_json::{json, Value};

use crate::{types::GatewayModelDescriptor, GPT53_CODEX_MODEL_ID, GPT53_CODEX_SPARK_MODEL_ID};

const GATEWAY_MODELS_OWNER: &str = "static-flow";
const DEFAULT_EFFECTIVE_CONTEXT_WINDOW_PERCENT: u64 = 95;
// Seed synced from openai/codex main at
// 49e95cc73f4eb2999b1d14f863c009168df6122b, excluding unpublished daybreak
// models. Operator-synced upstream catalogs overlay it at runtime.
const BUNDLED_CODEX_MODELS_JSON: &str = include_str!("../codex_models.json");
// Reserve settings are account-specific, so it never gets a shared profile.
const ACCOUNT_SPECIFIC_MODEL_SLUG: &str = "gpt-reserve";
static CODEX_MODEL_REGISTRY: LazyLock<Result<CodexModelRegistry, String>> =
    LazyLock::new(|| CodexModelRegistry::bundled().map_err(|err| err.to_string()));

/// Trusted request-transport capabilities parsed from a Codex model catalog.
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
    /// Effective context window declared by the catalog.
    pub context_window: Option<u64>,
    /// Maximum context window declared by the catalog.
    pub max_context_window: Option<u64>,
    /// Percentage of the context window available after protocol/output
    /// headroom.
    pub effective_context_window_percent: u64,
}

fn parse_transport_profile(slug: &str, model: &Value) -> Result<CodexModelTransportProfile> {
    // Codex uses the template as literal text and promotes the legacy
    // top-level field only when the template is absent.
    let base_instructions = model
        .pointer("/model_messages/instructions_template")
        .and_then(Value::as_str)
        .or_else(|| model.get("base_instructions").and_then(Value::as_str))
        .ok_or_else(|| {
            anyhow!(
                "model `{slug}` is missing both `base_instructions` and \
                 `model_messages.instructions_template`"
            )
        })?
        .to_string();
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
    Ok(CodexModelTransportProfile {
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
        base_instructions,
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
    })
}

/// Where the registry learned a model's current catalog entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CodexModelOrigin {
    /// The catalog compiled into this binary.
    Bundled,
    /// The catalog an operator last synced from the upstream `/models`
    /// endpoint.
    Upstream,
}

/// Registry changes made by installing a synced catalog.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct CodexModelCatalogUpdate {
    /// Models the registry did not know before.
    pub added: Vec<String>,
    /// Known models whose catalog entry changed.
    pub updated: Vec<String>,
}

/// One model registered for Codex routing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CodexModelCatalogModel {
    /// Canonical upstream model id.
    pub slug: String,
    /// Display name advertised by the catalog.
    pub display_name: Option<String>,
    /// Picker visibility advertised by the catalog.
    pub visibility: Option<String>,
    /// Minimum Codex client version that may expose this model.
    pub minimal_client_version: String,
    /// Whether the model requires the Responses Lite wire contract.
    pub use_responses_lite: bool,
    /// Catalog that supplied the current entry.
    pub origin: CodexModelOrigin,
}

/// A freshly fetched upstream catalog merged into the persisted one.
#[derive(Debug, Clone, PartialEq)]
pub struct MergedCodexModelCatalog {
    /// Catalog to persist and install: every previously synced model, with
    /// entries from the fresh fetch replacing same-slug predecessors.
    pub catalog: Value,
    /// Slugs present in the fresh fetch.
    pub fetched_models: Vec<String>,
}

#[derive(Debug)]
struct CatalogEntry {
    /// Public catalog item, without the legacy top-level instructions field.
    item: Value,
    profile: Arc<CodexModelTransportProfile>,
    origin: CodexModelOrigin,
}

#[derive(Debug, Default)]
struct RegistrySnapshot {
    entries: HashMap<String, Arc<CatalogEntry>>,
}

impl RegistrySnapshot {
    /// Entries in Codex picker order: ascending priority, then slug.
    fn ordered_entries(&self) -> Vec<(&str, &CatalogEntry)> {
        let mut entries = self
            .entries
            .iter()
            .map(|(slug, entry)| (slug.as_str(), entry.as_ref()))
            .collect::<Vec<_>>();
        entries.sort_by(|(left_slug, left), (right_slug, right)| {
            catalog_priority(&left.item)
                .cmp(&catalog_priority(&right.item))
                .then_with(|| left_slug.cmp(right_slug))
        });
        entries
    }
}

fn catalog_priority(item: &Value) -> i64 {
    item.get("priority")
        .and_then(Value::as_i64)
        .unwrap_or(i64::MAX)
}

/// Shared-routing models of one catalog by trimmed slug. The account-specific
/// reserve model and repeated slugs are skipped; a model without a slug
/// rejects the catalog.
fn catalog_models(catalog: &Value) -> Result<Vec<(&str, &Value)>> {
    let models = catalog
        .get("models")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("Codex model catalog is missing a models array"))?;
    let mut seen = HashSet::new();
    let mut usable = Vec::with_capacity(models.len());
    for model in models {
        let slug = model
            .get("slug")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|slug| !slug.is_empty())
            .ok_or_else(|| anyhow!("Codex model catalog contains a model without a slug"))?;
        if slug != ACCOUNT_SPECIFIC_MODEL_SLUG && seen.insert(slug) {
            usable.push((slug, model));
        }
    }
    if usable.is_empty() {
        return Err(anyhow!("Codex model catalog contains no usable models"));
    }
    Ok(usable)
}

/// Parse a whole catalog. Like Codex's own decoder, one unusable model rejects
/// the catalog instead of being dropped silently.
fn parse_catalog_entries(
    catalog: &Value,
    origin: CodexModelOrigin,
) -> Result<Vec<(String, CatalogEntry)>> {
    catalog_models(catalog)?
        .into_iter()
        .map(|(slug, model)| {
            let profile = parse_transport_profile(slug, model)?;
            let mut item = model.clone();
            if let Some(object) = item.as_object_mut() {
                object.insert("slug".to_string(), Value::String(slug.to_string()));
                object.remove("base_instructions");
            }
            Ok((slug.to_string(), CatalogEntry {
                item,
                profile: Arc::new(profile),
                origin,
            }))
        })
        .collect()
}

/// Merge a freshly fetched upstream catalog into the previously persisted one.
///
/// Models are added or replaced but never removed: one account's catalog can
/// omit models that other accounts serve, and upstream still rejects a model
/// the selected account cannot use. Raw entries, including legacy
/// `base_instructions`, are kept so the result reinstalls after a restart.
pub fn merge_synced_model_catalog(
    previous: Option<&Value>,
    fetched: &Value,
) -> Result<MergedCodexModelCatalog> {
    let mut models = match previous {
        Some(previous) => catalog_models(previous)?
            .into_iter()
            .map(|(slug, model)| (slug.to_string(), model.clone()))
            .collect(),
        None => Vec::new(),
    };
    let mut fetched_models = Vec::new();
    for (slug, model) in catalog_models(fetched)? {
        parse_transport_profile(slug, model)?;
        let mut model = model.clone();
        if let Some(object) = model.as_object_mut() {
            object.insert("slug".to_string(), Value::String(slug.to_string()));
        }
        match models.iter_mut().find(|(known, _)| known == slug) {
            Some(entry) => entry.1 = model,
            None => models.push((slug.to_string(), model)),
        }
        fetched_models.push(slug.to_string());
    }
    Ok(MergedCodexModelCatalog {
        catalog: json!({ "models": models.into_iter().map(|(_, model)| model).collect::<Vec<_>>() }),
        fetched_models,
    })
}

/// Read-mostly Codex model registry: the bundled catalog overlaid with the
/// last installed synced catalog. Writers validate a whole catalog before
/// swapping in a new snapshot, so readers never observe a partial install.
#[derive(Debug)]
pub struct CodexModelRegistry {
    bundled: HashMap<String, Arc<CatalogEntry>>,
    snapshot: RwLock<Arc<RegistrySnapshot>>,
}

impl CodexModelRegistry {
    /// Build a registry that knows only the bundled catalog.
    pub fn bundled() -> Result<Self> {
        let catalog = serde_json::from_str::<Value>(BUNDLED_CODEX_MODELS_JSON)?;
        let bundled = parse_catalog_entries(&catalog, CodexModelOrigin::Bundled)?
            .into_iter()
            .map(|(slug, entry)| (slug, Arc::new(entry)))
            .collect::<HashMap<_, _>>();
        Ok(Self {
            snapshot: RwLock::new(Arc::new(RegistrySnapshot {
                entries: bundled.clone(),
            })),
            bundled,
        })
    }

    fn snapshot(&self) -> Arc<RegistrySnapshot> {
        Arc::clone(&self.snapshot.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Transport profile for one canonical model id.
    pub fn profile(&self, model: &str) -> Option<Arc<CodexModelTransportProfile>> {
        self.snapshot
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .entries
            .get(model)
            .map(|entry| Arc::clone(&entry.profile))
    }

    /// Install a synced upstream catalog over the bundled one, replacing any
    /// previously installed synced catalog.
    pub fn install_synced_catalog(&self, catalog: &Value) -> Result<CodexModelCatalogUpdate> {
        let mut entries = self.bundled.clone();
        for (slug, entry) in parse_catalog_entries(catalog, CodexModelOrigin::Upstream)? {
            entries.insert(slug, Arc::new(entry));
        }
        let mut current = self
            .snapshot
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let mut update = CodexModelCatalogUpdate::default();
        for (slug, entry) in &entries {
            match current.entries.get(slug) {
                None => update.added.push(slug.clone()),
                Some(previous) if previous.item != entry.item => update.updated.push(slug.clone()),
                Some(_) => {},
            }
        }
        *current = Arc::new(RegistrySnapshot {
            entries,
        });
        update.added.sort();
        update.updated.sort();
        Ok(update)
    }

    /// Registered models in picker order.
    pub fn models(&self) -> Vec<CodexModelCatalogModel> {
        self.snapshot()
            .ordered_entries()
            .into_iter()
            .map(|(slug, entry)| CodexModelCatalogModel {
                slug: slug.to_string(),
                display_name: catalog_string(&entry.item, "display_name"),
                visibility: catalog_string(&entry.item, "visibility"),
                minimal_client_version: entry.profile.minimal_client_version.clone(),
                use_responses_lite: entry.profile.use_responses_lite,
                origin: entry.origin,
            })
            .collect()
    }

    fn public_catalog(&self) -> Value {
        let models = self
            .snapshot()
            .ordered_entries()
            .into_iter()
            .map(|(_, entry)| entry.item.clone())
            .collect::<Vec<_>>();
        json!({ "models": models })
    }

    fn filter_catalog_for_client_version(
        &self,
        mut value: Value,
        client_version: &str,
    ) -> Result<Value> {
        let snapshot = self.snapshot();
        let models = value
            .get_mut("models")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| anyhow!("upstream models payload is missing a models array"))?;
        models.retain_mut(|item| {
            let Some(slug) = item.get("slug").and_then(Value::as_str) else {
                return false;
            };
            let Some(entry) = snapshot.entries.get(slug) else {
                // Retain reserve only from the account's own advertisement,
                // including its capabilities.
                return slug == ACCOUNT_SPECIFIC_MODEL_SLUG
                    && item
                        .get("minimal_client_version")
                        .and_then(Value::as_str)
                        .is_none_or(|minimum| {
                            codex_client_version_meets_minimum(client_version, minimum)
                        });
            };
            if !codex_model_is_version_compatible(&entry.profile, client_version) {
                return false;
            }
            apply_trusted_profile_to_catalog_item(item, &entry.profile);
            true
        });
        if models.is_empty() {
            return Err(anyhow!(
                "Codex catalog contains no models for client version {client_version}"
            ));
        }
        Ok(value)
    }
}

fn catalog_string(item: &Value, field: &str) -> Option<String> {
    item.get(field)
        .and_then(Value::as_str)
        .map(ToString::to_string)
}

fn registry() -> Result<&'static CodexModelRegistry> {
    CODEX_MODEL_REGISTRY
        .as_ref()
        .map_err(|err| anyhow!(err.clone()))
}

/// Look up the registered transport profile for one canonical model id.
pub fn codex_model_transport_profile(
    model: &str,
) -> Result<Option<Arc<CodexModelTransportProfile>>> {
    Ok(registry()?.profile(model))
}

/// Install a synced upstream catalog into the process-wide registry.
pub fn install_synced_model_catalog(catalog: &Value) -> Result<CodexModelCatalogUpdate> {
    registry()?.install_synced_catalog(catalog)
}

/// Models registered in the process-wide registry, in picker order.
pub fn codex_model_catalog_models() -> Result<Vec<CodexModelCatalogModel>> {
    Ok(registry()?.models())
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

/// Normalize an account-specific catalog and restrict it to registered models
/// and their trusted capabilities at the effective client version.
pub fn normalize_public_model_catalog_value_for_client_version(
    value: Value,
    map_gpt53_codex_to_spark: bool,
    client_version: &str,
) -> Result<Value> {
    let value = normalize_public_model_catalog_value(value, map_gpt53_codex_to_spark)?;
    registry()?.filter_catalog_for_client_version(value, client_version)
}

/// Build the standalone service's default public model catalog.
pub fn default_public_model_catalog_value() -> Result<Value> {
    default_public_model_catalog_value_for_client_version(DEFAULT_CODEX_CLIENT_VERSION)
}

/// Build the standalone service's public catalog for one effective client
/// version from every registered model.
pub fn default_public_model_catalog_value_for_client_version(
    client_version: &str,
) -> Result<Value> {
    let registry = registry()?;
    registry.filter_catalog_for_client_version(registry.public_catalog(), client_version)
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
    use serde_json::{json, Value};

    use super::{
        append_client_version_query, codex_model_transport_profile, gateway_models_owner,
        merge_synced_model_catalog, normalize_public_model_catalog_value_for_client_version,
        parse_public_model_catalog_json, CodexModelOrigin, CodexModelRegistry,
        BUNDLED_CODEX_MODELS_JSON,
    };

    fn bundled_registry() -> CodexModelRegistry {
        CodexModelRegistry::bundled().expect("bundled catalog parses")
    }

    fn slugs(value: &Value) -> Vec<String> {
        value["models"]
            .as_array()
            .expect("models array")
            .iter()
            .filter_map(|item| item["slug"].as_str().map(ToString::to_string))
            .collect()
    }

    fn bundled_catalog_item(slug: &str) -> Value {
        let catalog: Value =
            serde_json::from_str(BUNDLED_CODEX_MODELS_JSON).expect("bundled catalog parses");
        catalog["models"]
            .as_array()
            .expect("models array")
            .iter()
            .find(|item| item["slug"] == slug)
            .cloned()
            .expect("bundled model exists")
    }

    fn upstream_model(slug: &str, priority: i64) -> Value {
        json!({
            "slug": slug,
            "display_name": slug,
            "priority": priority,
            "visibility": "list",
            "minimal_client_version": "0.155.0",
            "use_responses_lite": true,
            "supports_parallel_tool_calls": true,
            "tool_mode": "code_mode_only",
            "supported_reasoning_levels": [{"effort": "low", "description": "fast"}],
            "default_reasoning_level": "low",
            "model_messages": {"instructions_template": "live template"}
        })
    }

    #[test]
    fn reserve_catalog_requires_an_upstream_advertisement() {
        let registry = bundled_registry();
        let catalog = json!({"models":[{"slug":"gpt-reserve", "minimal_client_version":"0.153.4", "base_instructions":"account policy", "use_responses_lite":false}]});
        let normalized = registry
            .filter_catalog_for_client_version(catalog.clone(), "0.153.4")
            .expect("valid protocol fixture");
        assert_eq!(normalized, catalog);
        assert!(registry
            .filter_catalog_for_client_version(catalog, "0.152.0")
            .is_err());
        let bundled = super::default_public_model_catalog_value_for_client_version("0.153.4")
            .expect("valid protocol fixture");
        assert!(!slugs(&bundled).contains(&"gpt-reserve".to_string()));
    }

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
        for model in models {
            let expected_shell = match model["slug"].as_str() {
                Some("gpt-6-sol" | "gpt-6-luna") => "shell_command",
                _ => "unified_exec",
            };
            assert_eq!(model["shell_type"], expected_shell, "model={}", model["slug"]);
        }
    }

    #[test]
    fn default_public_model_catalog_tracks_bundled_codex_models() {
        let value = super::default_public_model_catalog_value()
            .expect("default model catalog should build");
        let slugs = slugs(&value);

        assert_eq!(slugs[..3], ["gpt-6-astra", "gpt-6-sol", "gpt-6-luna"]);
        assert!(slugs.contains(&"gpt-5.5".to_string()));
        assert!(!slugs.contains(&"gpt-5.2".to_string()));
        assert!(!slugs.contains(&"gpt-5.4-mini".to_string()));
        assert!(slugs.contains(&"gpt-5.6-sol".to_string()));
        assert!(slugs.contains(&"gpt-5.6-terra".to_string()));
        assert!(slugs.contains(&"gpt-5.6-luna".to_string()));
        assert!(!slugs.contains(&"gpt-5.3-codex".to_string()));
        assert!(!slugs.contains(&"gpt-5.5-mini".to_string()));

        for model in value["models"]
            .as_array()
            .expect("models should be an array")
        {
            let enables_usage_instructions = !matches!(
                model["slug"].as_str(),
                Some("codex-auto-review" | "gpt-6-astra" | "gpt-6-sol" | "gpt-6-luna")
            );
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

        assert!(!slugs(&old).contains(&"gpt-5.6-luna".to_string()));
        assert!(slugs(&current).contains(&"gpt-5.6-luna".to_string()));
    }

    #[test]
    fn public_catalog_hides_gpt6_sol_and_luna_until_effective_client_0155() {
        let old = super::default_public_model_catalog_value_for_client_version("0.154.0")
            .expect("old-version catalog should build");
        let current = super::default_public_model_catalog_value_for_client_version("0.155.1")
            .expect("current-version catalog should build");

        for model in ["gpt-6-sol", "gpt-6-luna"] {
            assert!(!slugs(&old).contains(&model.to_string()), "model={model}");
            assert!(slugs(&current).contains(&model.to_string()), "model={model}");
        }
    }

    #[test]
    fn live_catalog_cannot_grant_unregistered_models_or_transport_capabilities() {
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
    fn synced_catalog_install_adds_models_without_dropping_bundled_ones() {
        let registry = bundled_registry();
        let mut changed_luna = bundled_catalog_item("gpt-5.6-luna");
        changed_luna["description"] = json!("changed upstream description");
        let catalog = json!({"models": [upstream_model("gpt-7-test", 0), changed_luna]});

        let update = registry
            .install_synced_catalog(&catalog)
            .expect("synced catalog installs");

        assert_eq!(update.added, ["gpt-7-test"]);
        assert_eq!(update.updated, ["gpt-5.6-luna"]);
        let profile = registry.profile("gpt-7-test").expect("new model routes");
        assert_eq!(profile.base_instructions, "live template");
        assert!(profile.use_responses_lite);
        assert!(registry.profile("gpt-5.5").is_some());

        let public = registry
            .filter_catalog_for_client_version(registry.public_catalog(), "0.155.1")
            .expect("public catalog builds");
        assert_eq!(slugs(&public)[0], "gpt-7-test");
        assert!(slugs(&public).contains(&"gpt-6-sol".to_string()));
        assert!(!slugs(
            &registry
                .filter_catalog_for_client_version(registry.public_catalog(), "0.154.0")
                .expect("old-version catalog builds")
        )
        .contains(&"gpt-7-test".to_string()));

        let models = registry.models();
        assert_eq!(models[0].slug, "gpt-7-test");
        let origin = |slug: &str| {
            models
                .iter()
                .find(|model| model.slug == slug)
                .map(|model| model.origin)
        };
        assert_eq!(origin("gpt-7-test"), Some(CodexModelOrigin::Upstream));
        assert_eq!(origin("gpt-5.6-luna"), Some(CodexModelOrigin::Upstream));
        assert_eq!(origin("gpt-5.5"), Some(CodexModelOrigin::Bundled));

        let repeat = registry
            .install_synced_catalog(&catalog)
            .expect("repeat catalog installs");
        assert!(repeat.added.is_empty() && repeat.updated.is_empty());
    }

    #[test]
    fn synced_catalog_install_replaces_the_previous_overlay_only() {
        let registry = bundled_registry();
        registry
            .install_synced_catalog(&json!({"models": [upstream_model("gpt-7-a", 0)]}))
            .expect("first catalog installs");

        let update = registry
            .install_synced_catalog(&json!({"models": [upstream_model("gpt-7-b", 0)]}))
            .expect("second catalog installs");

        assert_eq!(update.added, ["gpt-7-b"]);
        assert!(registry.profile("gpt-7-a").is_none());
        assert!(registry.profile("gpt-6-sol").is_some());
    }

    #[test]
    fn synced_catalog_merge_keeps_previous_models_and_prefers_fresh_entries() {
        let mut stale = upstream_model("gpt-7-a", 3);
        stale["description"] = json!("stale");
        let previous = json!({"models": [stale, upstream_model("gpt-7-old", 4)]});
        let mut fresh = upstream_model(" gpt-7-a ", 1);
        fresh["description"] = json!("fresh");
        let mut legacy = upstream_model("gpt-7-legacy", 2);
        legacy
            .as_object_mut()
            .expect("model object")
            .remove("model_messages");
        legacy["base_instructions"] = json!("legacy instructions");
        let fetched = json!({"models": [
            fresh,
            {"slug": "gpt-reserve", "base_instructions": "account policy"},
            legacy
        ]});

        let merged = merge_synced_model_catalog(Some(&previous), &fetched).expect("catalog merges");

        assert_eq!(merged.fetched_models, ["gpt-7-a", "gpt-7-legacy"]);
        assert_eq!(slugs(&merged.catalog), ["gpt-7-a", "gpt-7-old", "gpt-7-legacy"]);
        assert_eq!(merged.catalog["models"][0]["description"], "fresh");
        assert_eq!(merged.catalog["models"][2]["base_instructions"], "legacy instructions");

        let registry = bundled_registry();
        registry
            .install_synced_catalog(&merged.catalog)
            .expect("merged catalog installs");
        assert_eq!(
            registry
                .profile("gpt-7-legacy")
                .expect("legacy model routes after reinstall")
                .base_instructions,
            "legacy instructions"
        );
    }

    #[test]
    fn synced_catalog_is_rejected_whole_when_a_model_lacks_instructions() {
        let registry = bundled_registry();
        let mut broken = upstream_model("gpt-7-broken", 1);
        broken
            .as_object_mut()
            .expect("model object")
            .remove("model_messages");
        let catalog = json!({"models": [upstream_model("gpt-7-test", 0), broken]});

        let merge_err =
            merge_synced_model_catalog(None, &catalog).expect_err("merge rejects the catalog");
        let install_err = registry
            .install_synced_catalog(&catalog)
            .expect_err("install rejects the catalog");

        assert!(merge_err.to_string().contains("gpt-7-broken"));
        assert!(install_err.to_string().contains("gpt-7-broken"));
        assert!(registry.profile("gpt-7-test").is_none());
    }

    #[test]
    fn synced_legacy_base_instructions_stay_out_of_the_public_catalog() {
        let registry = bundled_registry();
        let mut legacy = upstream_model("gpt-7-legacy", 0);
        legacy
            .as_object_mut()
            .expect("model object")
            .remove("model_messages");
        legacy["base_instructions"] = json!("legacy instructions");

        registry
            .install_synced_catalog(&json!({"models": [legacy]}))
            .expect("legacy catalog installs");

        let public = registry.public_catalog();
        let item = public["models"]
            .as_array()
            .expect("models array")
            .iter()
            .find(|item| item["slug"] == "gpt-7-legacy")
            .expect("legacy item listed");
        assert!(item.get("base_instructions").is_none());
    }

    #[test]
    fn synced_catalog_never_registers_account_specific_reserve() {
        let registry = bundled_registry();
        let catalog = json!({"models": [
            {"slug": "gpt-reserve", "base_instructions": "account policy"},
            upstream_model("gpt-7-test", 0)
        ]});

        let update = registry
            .install_synced_catalog(&catalog)
            .expect("catalog installs");

        assert_eq!(update.added, ["gpt-7-test"]);
        assert!(registry.profile("gpt-reserve").is_none());
        assert!(merge_synced_model_catalog(
            None,
            &json!({"models": [{"slug": "gpt-reserve", "base_instructions": "policy"}]})
        )
        .is_err());
    }

    #[test]
    fn bundled_lite_transport_profiles_match_current_codex_catalog() {
        for model in [
            "gpt-6-sol",
            "gpt-6-luna",
            "gpt-5.6-luna",
            "gpt-5.6-sol",
            "gpt-5.6-terra",
            "codex-auto-review",
        ] {
            let profile = codex_model_transport_profile(model)
                .expect("profile catalog should parse")
                .expect("Lite model profile should exist");

            assert!(profile.use_responses_lite, "model={model}");
            assert!(profile.supports_parallel_tool_calls, "model={model}");
            assert_eq!(profile.tool_mode.as_deref(), Some("code_mode_only"));
            assert!(profile.supported_reasoning_efforts.contains("max"));
            assert!(profile.base_instructions.starts_with("You are Codex"));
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
        for model in ["gpt-6-sol", "gpt-6-luna"] {
            let profile = codex_model_transport_profile(model)
                .expect("profile catalog should parse")
                .expect("GPT-6 model profile should exist");
            assert_eq!(profile.minimal_client_version, "0.155.0");
        }
    }

    #[test]
    fn bundled_profile_instructions_are_the_literal_catalog_template() {
        for model in ["gpt-5.5", "gpt-6-sol"] {
            let profile = codex_model_transport_profile(model)
                .expect("profile catalog should parse")
                .expect("model profile should exist");
            assert_eq!(
                profile.base_instructions,
                bundled_catalog_item(model)["model_messages"]["instructions_template"]
                    .as_str()
                    .expect("bundled template"),
                "model={model}"
            );
        }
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
    fn no_bundled_model_yet_accepts_durable_reasoning_effort_updates() {
        // Codex gates `configuration_update` reasoning items on this capability
        // and no upstream model advertises it yet, so every bundled profile must
        // read false. When a model does turn it on, this test fails on purpose:
        // the gateway then has to decide whether to keep forwarding durable
        // effort items for that model or defer to the request-level effort.
        let snapshot = bundled_registry().snapshot();
        assert!(!snapshot.entries.is_empty());
        for (slug, entry) in &snapshot.entries {
            assert!(
                !entry.profile.supports_reasoning_effort_updates,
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
        assert!(data.iter().any(|item| item["id"] == "gpt-6-sol"));
        assert!(data.iter().any(|item| item["id"] == "gpt-6-luna"));
    }
}
