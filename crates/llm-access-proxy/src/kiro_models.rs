//! Runtime Kiro model catalog and global request profiles.

use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};

use anyhow::{bail, ensure};
use llm_access_core::store::{
    AdminKiroModelProfile, KiroSystemPromptTokenOffset, DEFAULT_KIRO_SYSTEM_PROMPT_TOKEN_OFFSET,
    KIRO_MODEL_PROFILE_KIND_BUILTIN_OVERRIDE, KIRO_MODEL_PROFILE_KIND_CUSTOM,
};
use llm_access_kiro::anthropic::{model, types::ModelsResponse, SUPPORTED_MODEL_CATALOG};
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

#[derive(Debug, Clone)]
struct KiroModelSnapshot {
    records: BTreeMap<String, AdminKiroModelProfile>,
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
        Ok(Self {
            inner: Arc::new(RwLock::new(build_snapshot(records)?)),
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
        let mut records = self
            .inner
            .read()
            .map_err(|_| anyhow::anyhow!("Kiro model registry lock poisoned"))?
            .records
            .clone();
        records.insert(record.model_id.clone(), record);
        self.replace(records.into_values().collect())
    }

    pub fn remove(&self, model_id: &str) -> anyhow::Result<()> {
        let mut records = self
            .inner
            .read()
            .map_err(|_| anyhow::anyhow!("Kiro model registry lock poisoned"))?
            .records
            .clone();
        records.remove(model_id);
        self.replace(records.into_values().collect())
    }

    fn replace(&self, records: Vec<AdminKiroModelProfile>) -> anyhow::Result<()> {
        let snapshot = build_snapshot(records)?;
        *self
            .inner
            .write()
            .map_err(|_| anyhow::anyhow!("Kiro model registry lock poisoned"))? = snapshot;
        Ok(())
    }
}

fn builtin_catalog() -> BTreeMap<&'static str, (&'static str, i64)> {
    SUPPORTED_MODEL_CATALOG
        .iter()
        .map(|(id, display_name, created)| (*id, (*display_name, *created)))
        .collect()
}

fn build_snapshot(records: Vec<AdminKiroModelProfile>) -> anyhow::Result<KiroModelSnapshot> {
    let builtins = builtin_catalog();
    let mut record_map = BTreeMap::new();
    for record in records {
        ensure!(!record_map.contains_key(&record.model_id), "duplicate Kiro model profile");
        validate_record(&record, &builtins)?;
        record_map.insert(record.model_id.clone(), record);
    }

    let mut models = BTreeMap::new();
    for (model_id, (display_name, created)) in &builtins {
        let override_record = record_map.get(*model_id);
        let target_model_id = override_record
            .map(|record| record.target_model_id.as_str())
            .unwrap_or(model_id);
        let max_tokens = target_max_tokens(target_model_id, &builtins)?;
        models.insert((*model_id).to_string(), ManagedKiroModel {
            model_id: (*model_id).to_string(),
            display_name: override_record
                .map(|record| record.display_name.clone())
                .unwrap_or_else(|| (*display_name).to_string()),
            target_model_id: target_model_id.to_string(),
            system_prompt: override_record.and_then(|record| record.system_prompt.clone()),
            subtract_system_prompt_tokens: override_record
                .is_some_and(|record| record.subtract_system_prompt_tokens),
            system_prompt_token_offset: override_record
                .map(|record| record.system_prompt_token_offset)
                .unwrap_or(DEFAULT_KIRO_SYSTEM_PROMPT_TOKEN_OFFSET),
            enabled: true,
            builtin: true,
            overridden: override_record.is_some(),
            authoritative_target: override_record.is_some(),
            created_at_ms: override_record.map_or(*created * 1_000, |record| record.created_at_ms),
            updated_at_ms: override_record.map_or(*created * 1_000, |record| record.updated_at_ms),
            created: *created,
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
        models,
    })
}

fn target_max_tokens(
    target_model_id: &str,
    builtins: &BTreeMap<&str, (&str, i64)>,
) -> anyhow::Result<i32> {
    if !builtins.contains_key(target_model_id) {
        bail!("unknown Kiro target model `{target_model_id}`");
    }
    Ok(32_000)
}

fn validate_record(
    record: &AdminKiroModelProfile,
    builtins: &BTreeMap<&str, (&str, i64)>,
) -> anyhow::Result<()> {
    ensure!(!record.model_id.trim().is_empty(), "Kiro model id is empty");
    ensure!(record.model_id == record.model_id.trim(), "Kiro model id is not normalized");
    ensure!(record.model_id.len() <= MAX_MODEL_ID_BYTES, "Kiro model id is too long");
    ensure!(
        !record
            .model_id
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control()),
        "Kiro model id contains whitespace or control characters"
    );
    ensure!(!record.display_name.trim().is_empty(), "Kiro display name is empty");
    ensure!(record.display_name.len() <= MAX_DISPLAY_NAME_BYTES, "Kiro display name is too long");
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
}
