//! Runtime Kiro model catalog and global request profiles.
//!
//! Built-in models are the bundled catalog plus the models an operator last
//! synced from the upstream Kiro catalog that no bundled id already routes to.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, RwLock},
};

use anyhow::{bail, ensure};
use llm_access_core::store::{
    AdminKiroModelProfile, KiroSystemPromptTokenOffset, DEFAULT_KIRO_SYSTEM_PROMPT_TOKEN_OFFSET,
    KIRO_MODEL_PROFILE_KIND_BUILTIN_OVERRIDE, KIRO_MODEL_PROFILE_KIND_CUSTOM,
};
use llm_access_kiro::anthropic::{
    converter::map_model, model, types::ModelsResponse, SUPPORTED_MODEL_CATALOG,
};
use sha2::{Digest, Sha256};

const MAX_MODEL_ID_BYTES: usize = 128;
const MAX_DISPLAY_NAME_BYTES: usize = 128;
const MAX_SYSTEM_PROMPT_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedKiroModel {
    pub model_id: String,
    pub display_name: String,
    pub target_model_id: String,
    pub system_prompt: Option<String>,
    pub subtract_system_prompt_tokens: bool,
    pub system_prompt_token_offset: u64,
    pub enabled: bool,
    pub builtin: bool,
    /// Built-in model that came from the synced upstream catalog; it routes to
    /// Kiro by its exact id.
    pub upstream: bool,
    pub overridden: bool,
    pub authoritative_target: bool,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub created: i64,
    pub max_tokens: i32,
}

impl ManagedKiroModel {
    pub fn system_prompt_bytes(&self) -> usize {
        self.system_prompt.as_deref().map_or(0, str::len)
    }

    pub fn system_prompt_sha256(&self) -> Option<String> {
        self.system_prompt.as_deref().map(|prompt| {
            let mut hasher = Sha256::new();
            hasher.update(prompt.as_bytes());
            hasher
                .finalize()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect()
        })
    }

    pub fn system_prompt_token_offset_policy(&self) -> KiroSystemPromptTokenOffset {
        KiroSystemPromptTokenOffset {
            enabled: self.subtract_system_prompt_tokens,
            tokens: self.system_prompt_token_offset,
        }
    }
}

/// One model from the operator-synced upstream Kiro catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KiroUpstreamModel {
    pub model_id: String,
    pub display_name: String,
    /// Unix seconds advertised as the model's creation time.
    pub created: i64,
}

#[derive(Debug, Clone)]
struct KiroModelSnapshot {
    records: BTreeMap<String, AdminKiroModelProfile>,
    upstream: Vec<KiroUpstreamModel>,
    models: BTreeMap<String, ManagedKiroModel>,
}

/// Read-mostly global model registry. Admin writes replace a validated snapshot
/// atomically; provider requests never query Postgres.
#[derive(Debug, Clone)]
pub struct KiroModelRegistry {
    inner: Arc<RwLock<KiroModelSnapshot>>,
}

impl Default for KiroModelRegistry {
    fn default() -> Self {
        Self::from_records(Vec::new()).expect("built-in Kiro model catalog must be valid")
    }
}

impl KiroModelRegistry {
    pub fn from_records(records: Vec<AdminKiroModelProfile>) -> anyhow::Result<Self> {
        Self::new(records, Vec::new())
    }

    pub fn new(
        records: Vec<AdminKiroModelProfile>,
        upstream: Vec<KiroUpstreamModel>,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            inner: Arc::new(RwLock::new(build_snapshot(records, upstream)?)),
        })
    }

    pub fn resolve(&self, model_id: &str) -> Option<ManagedKiroModel> {
        self.inner.read().ok()?.models.get(model_id.trim()).cloned()
    }

    pub fn list(&self) -> Vec<ManagedKiroModel> {
        self.inner
            .read()
            .map(|snapshot| snapshot.models.values().cloned().collect())
            .unwrap_or_default()
    }

    /// Whether the id names a built-in model from the synced upstream catalog.
    pub fn is_upstream_model(&self, model_id: &str) -> bool {
        self.inner.read().is_ok_and(|snapshot| {
            snapshot
                .models
                .get(model_id.trim())
                .is_some_and(|model| model.upstream)
        })
    }

    /// Kiro upstream id for a routed model id. Synced upstream models keep
    /// their exact id because the bundled mapping coerces unfamiliar Claude ids
    /// onto older model families.
    pub fn upstream_model_id(&self, model_id: &str) -> Option<String> {
        if self.is_upstream_model(model_id) {
            return Some(model_id.trim().to_string());
        }
        map_model(model_id)
    }

    pub fn public_models_response(&self) -> ModelsResponse {
        let data = self
            .list()
            .into_iter()
            .filter(|managed| managed.enabled)
            .map(|managed| {
                let mut entry = model(&managed.model_id, &managed.display_name, managed.created);
                entry.max_tokens = managed.max_tokens;
                entry
            })
            .collect();
        ModelsResponse {
            object: "list".to_string(),
            data,
        }
    }

    pub fn upsert(&self, record: AdminKiroModelProfile) -> anyhow::Result<()> {
        self.update(|records, _| {
            records.insert(record.model_id.clone(), record);
        })
    }

    pub fn remove(&self, model_id: &str) -> anyhow::Result<()> {
        self.update(|records, _| {
            records.remove(model_id);
        })
    }

    /// Replace the synced upstream catalog while keeping every model profile.
    pub fn replace_upstream_models(&self, models: Vec<KiroUpstreamModel>) -> anyhow::Result<()> {
        self.update(|_, upstream| *upstream = models)
    }

    fn update(
        &self,
        change: impl FnOnce(&mut BTreeMap<String, AdminKiroModelProfile>, &mut Vec<KiroUpstreamModel>),
    ) -> anyhow::Result<()> {
        let mut snapshot = self
            .inner
            .write()
            .map_err(|_| anyhow::anyhow!("Kiro model registry lock poisoned"))?;
        let mut records = snapshot.records.clone();
        let mut upstream = snapshot.upstream.clone();
        change(&mut records, &mut upstream);
        *snapshot = build_snapshot(records.into_values().collect(), upstream)?;
        Ok(())
    }
}

/// Bundled model ids that already route to one upstream Kiro model id.
pub fn bundled_kiro_aliases(upstream_model_id: &str) -> Vec<&'static str> {
    SUPPORTED_MODEL_CATALOG
        .iter()
        .map(|(id, ..)| *id)
        .filter(|id| {
            *id == upstream_model_id || map_model(id).as_deref() == Some(upstream_model_id)
        })
        .collect()
}

#[derive(Debug)]
struct BuiltinModel {
    display_name: String,
    created: i64,
    upstream: bool,
}

/// Bundled models plus synced upstream models that no bundled id routes to.
fn builtin_catalog(upstream: &[KiroUpstreamModel]) -> BTreeMap<String, BuiltinModel> {
    let mut builtins = SUPPORTED_MODEL_CATALOG
        .iter()
        .map(|(id, display_name, created)| {
            ((*id).to_string(), BuiltinModel {
                display_name: (*display_name).to_string(),
                created: *created,
                upstream: false,
            })
        })
        .collect::<BTreeMap<_, _>>();
    for model in upstream {
        if bundled_kiro_aliases(&model.model_id).is_empty() {
            builtins.insert(model.model_id.clone(), BuiltinModel {
                display_name: model.display_name.clone(),
                created: model.created,
                upstream: true,
            });
        }
    }
    builtins
}

fn build_snapshot(
    records: Vec<AdminKiroModelProfile>,
    upstream: Vec<KiroUpstreamModel>,
) -> anyhow::Result<KiroModelSnapshot> {
    let mut upstream_ids = BTreeSet::new();
    for model in &upstream {
        validate_model_id(&model.model_id)?;
        validate_display_name(&model.display_name)?;
        ensure!(
            upstream_ids.insert(model.model_id.as_str()),
            "duplicate upstream Kiro model `{}`",
            model.model_id
        );
    }
    let builtins = builtin_catalog(&upstream);
    let mut record_map = BTreeMap::new();
    for record in records {
        ensure!(!record_map.contains_key(&record.model_id), "duplicate Kiro model profile");
        validate_record(&record, &builtins)?;
        record_map.insert(record.model_id.clone(), record);
    }

    let mut models = BTreeMap::new();
    for (model_id, builtin) in &builtins {
        let override_record = record_map.get(model_id);
        let target_model_id = override_record
            .map(|record| record.target_model_id.as_str())
            .unwrap_or(model_id);
        let max_tokens = target_max_tokens(target_model_id, &builtins)?;
        models.insert(model_id.clone(), ManagedKiroModel {
            model_id: model_id.clone(),
            display_name: override_record
                .map(|record| record.display_name.clone())
                .unwrap_or_else(|| builtin.display_name.clone()),
            target_model_id: target_model_id.to_string(),
            system_prompt: override_record.and_then(|record| record.system_prompt.clone()),
            subtract_system_prompt_tokens: override_record
                .is_some_and(|record| record.subtract_system_prompt_tokens),
            system_prompt_token_offset: override_record
                .map(|record| record.system_prompt_token_offset)
                .unwrap_or(DEFAULT_KIRO_SYSTEM_PROMPT_TOKEN_OFFSET),
            enabled: true,
            builtin: true,
            upstream: builtin.upstream,
            overridden: override_record.is_some(),
            authoritative_target: override_record.is_some(),
            created_at_ms: override_record
                .map_or(builtin.created * 1_000, |record| record.created_at_ms),
            updated_at_ms: override_record
                .map_or(builtin.created * 1_000, |record| record.updated_at_ms),
            created: builtin.created,
            max_tokens,
        });
    }

    for record in record_map
        .values()
        .filter(|record| record.kind == KIRO_MODEL_PROFILE_KIND_CUSTOM)
    {
        let max_tokens = target_max_tokens(&record.target_model_id, &builtins)?;
        models.insert(record.model_id.clone(), ManagedKiroModel {
            model_id: record.model_id.clone(),
            display_name: record.display_name.clone(),
            target_model_id: record.target_model_id.clone(),
            system_prompt: record.system_prompt.clone(),
            subtract_system_prompt_tokens: record.subtract_system_prompt_tokens,
            system_prompt_token_offset: record.system_prompt_token_offset,
            enabled: record.enabled,
            builtin: false,
            upstream: false,
            overridden: true,
            authoritative_target: true,
            created_at_ms: record.created_at_ms,
            updated_at_ms: record.updated_at_ms,
            created: record.created_at_ms.div_euclid(1_000),
            max_tokens,
        });
    }

    Ok(KiroModelSnapshot {
        records: record_map,
        upstream,
        models,
    })
}

fn target_max_tokens(
    target_model_id: &str,
    builtins: &BTreeMap<String, BuiltinModel>,
) -> anyhow::Result<i32> {
    if !builtins.contains_key(target_model_id) {
        bail!("unknown Kiro target model `{target_model_id}`");
    }
    Ok(32_000)
}

fn validate_model_id(model_id: &str) -> anyhow::Result<()> {
    ensure!(!model_id.trim().is_empty(), "Kiro model id is empty");
    ensure!(model_id == model_id.trim(), "Kiro model id is not normalized");
    ensure!(model_id.len() <= MAX_MODEL_ID_BYTES, "Kiro model id is too long");
    ensure!(
        !model_id
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control()),
        "Kiro model id contains whitespace or control characters"
    );
    Ok(())
}

fn validate_display_name(display_name: &str) -> anyhow::Result<()> {
    ensure!(!display_name.trim().is_empty(), "Kiro display name is empty");
    ensure!(display_name.len() <= MAX_DISPLAY_NAME_BYTES, "Kiro display name is too long");
    Ok(())
}

fn validate_record(
    record: &AdminKiroModelProfile,
    builtins: &BTreeMap<String, BuiltinModel>,
) -> anyhow::Result<()> {
    validate_model_id(&record.model_id)?;
    validate_display_name(&record.display_name)?;
    ensure!(
        record
            .system_prompt
            .as_ref()
            .is_none_or(|prompt| prompt.len() <= MAX_SYSTEM_PROMPT_BYTES),
        "Kiro system prompt exceeds 1 MiB"
    );
    ensure!(
        builtins.contains_key(record.target_model_id.as_str()),
        "unknown Kiro target model `{}`",
        record.target_model_id
    );
    ensure!(
        record.system_prompt_token_offset <= 1_000_000,
        "Kiro system prompt token offset is too large"
    );
    match record.kind.as_str() {
        KIRO_MODEL_PROFILE_KIND_CUSTOM => ensure!(
            !builtins.contains_key(record.model_id.as_str()),
            "custom Kiro model collides with built-in `{}`",
            record.model_id
        ),
        KIRO_MODEL_PROFILE_KIND_BUILTIN_OVERRIDE => {
            ensure!(
                builtins.contains_key(record.model_id.as_str()),
                "built-in override references unknown model `{}`",
                record.model_id
            );
            ensure!(record.enabled, "built-in Kiro models cannot be disabled");
        },
        other => bail!("unknown Kiro model profile kind `{other}`"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn custom_model_inherits_target_capabilities_and_is_listed() {
        let registry = KiroModelRegistry::from_records(vec![AdminKiroModelProfile {
            model_id: "claude-fable-5".to_string(),
            kind: KIRO_MODEL_PROFILE_KIND_CUSTOM.to_string(),
            display_name: "Claude Fable 5".to_string(),
            target_model_id: "claude-opus-5".to_string(),
            system_prompt: Some("highest priority".to_string()),
            subtract_system_prompt_tokens: true,
            system_prompt_token_offset: 5_000,
            enabled: true,
            created_at_ms: 10_000,
            updated_at_ms: 10_000,
        }])
        .expect("registry");

        let fable = registry.resolve("claude-fable-5").expect("fable");
        assert_eq!(fable.target_model_id, "claude-opus-5");
        assert!(fable.authoritative_target);
        assert_eq!(fable.system_prompt.as_deref(), Some("highest priority"));
        assert!(fable.subtract_system_prompt_tokens);
        assert_eq!(fable.system_prompt_token_offset, 5_000);
        assert!(registry
            .public_models_response()
            .data
            .iter()
            .any(|model| model.id == "claude-fable-5"));
    }

    #[test]
    fn disabled_custom_model_resolves_but_is_hidden_from_catalog() {
        let registry = KiroModelRegistry::from_records(vec![AdminKiroModelProfile {
            model_id: "disabled-alias".to_string(),
            kind: KIRO_MODEL_PROFILE_KIND_CUSTOM.to_string(),
            display_name: "Disabled".to_string(),
            target_model_id: "claude-opus-5".to_string(),
            system_prompt: None,
            subtract_system_prompt_tokens: false,
            system_prompt_token_offset: DEFAULT_KIRO_SYSTEM_PROMPT_TOKEN_OFFSET,
            enabled: false,
            created_at_ms: 10_000,
            updated_at_ms: 10_000,
        }])
        .expect("registry");

        assert!(!registry.resolve("disabled-alias").expect("model").enabled);
        assert!(!registry
            .public_models_response()
            .data
            .iter()
            .any(|model| model.id == "disabled-alias"));
    }

    fn upstream_model(model_id: &str) -> KiroUpstreamModel {
        KiroUpstreamModel {
            model_id: model_id.to_string(),
            display_name: format!("{model_id} display"),
            created: 1_800_000_000,
        }
    }

    fn custom_alias(model_id: &str, target_model_id: &str) -> AdminKiroModelProfile {
        AdminKiroModelProfile {
            model_id: model_id.to_string(),
            kind: KIRO_MODEL_PROFILE_KIND_CUSTOM.to_string(),
            display_name: model_id.to_string(),
            target_model_id: target_model_id.to_string(),
            system_prompt: None,
            subtract_system_prompt_tokens: false,
            system_prompt_token_offset: DEFAULT_KIRO_SYSTEM_PROMPT_TOKEN_OFFSET,
            enabled: true,
            created_at_ms: 10_000,
            updated_at_ms: 10_000,
        }
    }

    #[test]
    fn synced_upstream_models_route_by_exact_id_without_duplicating_bundled_routes() {
        let registry =
            KiroModelRegistry::new(vec![custom_alias("house-sonnet", "claude-sonnet-4.7")], vec![
                upstream_model("claude-opus-4.8"),
                upstream_model("claude-sonnet-4.7"),
            ])
            .expect("registry");

        assert!(registry.resolve("claude-opus-4.8").is_none());
        assert_eq!(
            registry.upstream_model_id("claude-opus-4-8").as_deref(),
            Some("claude-opus-4.8")
        );
        let sonnet = registry.resolve("claude-sonnet-4.7").expect("synced model");
        assert!(sonnet.builtin && sonnet.upstream && !sonnet.overridden);
        assert_eq!(sonnet.display_name, "claude-sonnet-4.7 display");
        assert!(registry.is_upstream_model("claude-sonnet-4.7"));
        assert_eq!(
            registry.upstream_model_id("claude-sonnet-4.7").as_deref(),
            Some("claude-sonnet-4.7")
        );
        assert_eq!(map_model("claude-sonnet-4.7").as_deref(), Some("claude-sonnet-4.5"));
        assert_eq!(
            registry
                .resolve("house-sonnet")
                .expect("alias")
                .target_model_id,
            "claude-sonnet-4.7"
        );
        assert!(registry
            .public_models_response()
            .data
            .iter()
            .any(|model| model.id == "claude-sonnet-4.7"));
        assert_eq!(bundled_kiro_aliases("claude-opus-4.8"), [
            "claude-opus-4-8",
            "claude-opus-4-8-thinking"
        ]);
    }

    #[test]
    fn replacing_upstream_models_keeps_profiles_and_rejects_invalid_catalogs() {
        let registry =
            KiroModelRegistry::from_records(vec![custom_alias("house-opus", "claude-opus-5")])
                .expect("registry");

        registry
            .replace_upstream_models(vec![upstream_model("claude-lyric-1")])
            .expect("valid catalog");
        assert!(registry.resolve("house-opus").is_some());
        assert!(registry.is_upstream_model("claude-lyric-1"));

        let err = registry
            .replace_upstream_models(vec![upstream_model("bad id")])
            .expect_err("invalid id is rejected");
        assert!(err.to_string().contains("whitespace"));
        assert!(registry.is_upstream_model("claude-lyric-1"));
        assert!(registry
            .replace_upstream_models(vec![upstream_model("claude-x"), upstream_model("claude-x")])
            .is_err());
    }
}
