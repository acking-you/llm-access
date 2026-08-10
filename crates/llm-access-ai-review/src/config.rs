//! Runtime configuration and serializable control-plane types.

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize};

/// Supported model provider protocol families.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum ModelProvider {
    /// OpenAI Chat Completions-compatible endpoint.
    OpenaiCompatible,
    /// Anthropic Messages-compatible endpoint.
    Anthropic,
}

impl ModelProvider {
    /// Return the database representation.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::OpenaiCompatible => "openai-compatible",
            Self::Anthropic => "anthropic",
        }
    }

    /// Parse a database provider string.
    pub fn parse(value: &str) -> anyhow::Result<Self> {
        match value {
            "openai-compatible" => Ok(Self::OpenaiCompatible),
            "anthropic" => Ok(Self::Anthropic),
            other => anyhow::bail!("unsupported model provider `{other}`"),
        }
    }
}

/// One configurable model endpoint profile.
#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct ModelProfile {
    /// Stable database id.
    pub id: i64,
    /// Operator-facing name.
    pub name: String,
    /// Provider protocol family.
    pub provider: ModelProvider,
    /// Provider base URL.
    pub base_url: String,
    /// Model id sent to the provider.
    pub model: String,
    /// Environment variable that stores the API key.
    pub api_key_env: String,
    /// Manually configured API key. Never serialized into API responses or run
    /// snapshots.
    #[serde(skip)]
    pub api_key: Option<String>,
    /// Whether a manually configured API key is stored.
    pub has_api_key: bool,
    /// Optional sampling temperature.
    pub temperature: Option<f64>,
    /// Optional output token limit.
    pub max_tokens: Option<i64>,
    /// Provider request timeout.
    pub timeout_ms: i64,
    /// Whether this is the default profile for new runs.
    pub is_default: bool,
    /// Whether operators disabled this profile.
    pub disabled: bool,
    /// Latest model-test status.
    pub last_test_status: Option<String>,
    /// Latest model-test latency.
    pub last_test_latency_ms: Option<i64>,
    /// Latest model-test error.
    pub last_test_error: Option<String>,
    /// Latest model-test timestamp.
    pub last_tested_at_ms: Option<i64>,
    /// Creation timestamp.
    pub created_at_ms: i64,
    /// Update timestamp.
    pub updated_at_ms: i64,
}

impl fmt::Debug for ModelProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ModelProfile")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("provider", &self.provider)
            .field("base_url", &self.base_url)
            .field("model", &self.model)
            .field("api_key_env", &self.api_key_env)
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field("has_api_key", &self.has_api_key)
            .field("temperature", &self.temperature)
            .field("max_tokens", &self.max_tokens)
            .field("timeout_ms", &self.timeout_ms)
            .field("is_default", &self.is_default)
            .field("disabled", &self.disabled)
            .field("last_test_status", &self.last_test_status)
            .field("last_test_latency_ms", &self.last_test_latency_ms)
            .field("last_test_error", &self.last_test_error)
            .field("last_tested_at_ms", &self.last_tested_at_ms)
            .field("created_at_ms", &self.created_at_ms)
            .field("updated_at_ms", &self.updated_at_ms)
            .finish()
    }
}

/// Insert payload for a model profile.
#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct NewModelProfile {
    /// Operator-facing name.
    pub name: String,
    /// Provider protocol family.
    pub provider: ModelProvider,
    /// Provider base URL.
    pub base_url: String,
    /// Model id sent to the provider.
    pub model: String,
    /// Environment variable that stores the API key.
    pub api_key_env: String,
    /// Optional manually entered API key. Takes precedence over `api_key_env`.
    #[serde(default)]
    pub api_key: Option<String>,
    /// Optional sampling temperature.
    pub temperature: Option<f64>,
    /// Optional output token limit.
    pub max_tokens: Option<i64>,
    /// Provider request timeout.
    pub timeout_ms: i64,
    /// Whether this is the default profile for new runs.
    pub is_default: bool,
    /// Whether operators disabled this profile.
    #[serde(default)]
    pub disabled: bool,
}

/// Patch payload for a model profile.
#[derive(Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ModelProfilePatch {
    /// Optional operator-facing name.
    pub name: Option<String>,
    /// Optional provider protocol family.
    pub provider: Option<ModelProvider>,
    /// Optional provider base URL.
    pub base_url: Option<String>,
    /// Optional model id.
    pub model: Option<String>,
    /// Optional API-key env var name.
    pub api_key_env: Option<String>,
    /// Optional manual API-key update. Omit to preserve; use null to clear.
    #[serde(default, deserialize_with = "deserialize_api_key_patch")]
    pub api_key: Option<Option<String>>,
    /// Optional sampling temperature.
    pub temperature: Option<Option<f64>>,
    /// Optional output token limit.
    pub max_tokens: Option<Option<i64>>,
    /// Optional timeout.
    pub timeout_ms: Option<i64>,
    /// Optional default flag.
    pub is_default: Option<bool>,
    /// Optional disabled flag.
    pub disabled: Option<bool>,
}

fn deserialize_api_key_patch<'de, D>(deserializer: D) -> Result<Option<Option<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer).map(Some)
}

/// Immutable model settings copied onto a review run.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ModelProfileSnapshot {
    /// Profile id at run start.
    pub id: i64,
    /// Profile name at run start.
    pub name: String,
    /// Provider protocol family at run start.
    pub provider: ModelProvider,
    /// Provider base URL at run start.
    pub base_url: String,
    /// Model id at run start.
    pub model: String,
    /// API-key env var name at run start.
    pub api_key_env: String,
    /// Temperature at run start.
    pub temperature: Option<f64>,
    /// Output token limit at run start.
    pub max_tokens: Option<i64>,
    /// Timeout at run start.
    pub timeout_ms: i64,
}

impl From<&ModelProfile> for ModelProfileSnapshot {
    fn from(profile: &ModelProfile) -> Self {
        Self {
            id: profile.id,
            name: profile.name.clone(),
            provider: profile.provider.clone(),
            base_url: profile.base_url.clone(),
            model: profile.model.clone(),
            api_key_env: profile.api_key_env.clone(),
            temperature: profile.temperature,
            max_tokens: profile.max_tokens,
            timeout_ms: profile.timeout_ms,
        }
    }
}

/// Options for starting a review run.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RunRequest {
    /// Optional model profile id. When omitted, the default profile is used.
    pub model_profile_id: Option<i64>,
    /// Session status filter.
    pub status: String,
    /// Search filter.
    pub search: String,
    /// Maximum sessions to process.
    pub limit: usize,
    /// Record decisions without applying moderation writes.
    pub dry_run: bool,
    /// Reprocess hits already completed by the AI worker.
    pub rerun_reviewed: bool,
}

impl Default for RunRequest {
    fn default() -> Self {
        Self {
            model_profile_id: None,
            status: "banned".to_string(),
            search: String::new(),
            limit: 50,
            dry_run: false,
            rerun_reviewed: false,
        }
    }
}

/// Persisted loop state shown by the local console.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReviewLoopState {
    /// Singleton row id.
    pub id: i64,
    /// Whether the loop is enabled.
    pub enabled: bool,
    /// Poll interval in seconds.
    pub interval_seconds: i64,
    /// Maximum actionable sessions per run.
    pub batch_limit: i64,
    /// Active model profile id, if pinned.
    pub active_profile_id: Option<i64>,
    /// Current run id when a loop batch is running.
    pub current_run_id: Option<String>,
    /// Last created run id.
    pub last_run_id: Option<String>,
    /// Last tick timestamp.
    pub last_tick_at_ms: Option<i64>,
    /// Next planned tick timestamp.
    pub next_tick_at_ms: Option<i64>,
    /// Last loop error.
    pub last_error: Option<String>,
    /// Creation timestamp.
    pub created_at_ms: i64,
    /// Update timestamp.
    pub updated_at_ms: i64,
}

/// Patch payload for loop settings.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct LoopSettingsPatch {
    /// Optional enabled flag.
    pub enabled: Option<bool>,
    /// Optional interval seconds.
    pub interval_seconds: Option<i64>,
    /// Optional batch limit.
    pub batch_limit: Option<i64>,
    /// Optional pinned active profile id.
    pub active_profile_id: Option<Option<i64>>,
}

/// Request for probing models before a profile has been saved.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ModelProbeRequest {
    /// Optional saved profile whose stored manual key should be reused.
    #[serde(default)]
    pub model_profile_id: Option<i64>,
    /// Provider protocol family.
    pub provider: ModelProvider,
    /// Provider base URL.
    pub base_url: String,
    /// Environment variable that stores the API key.
    pub api_key_env: String,
    /// Optional manually entered API key.
    #[serde(default)]
    pub api_key: Option<String>,
}

/// CLI/server configuration derived from flags and environment variables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppConfig {
    /// Neon/Postgres control database URL.
    pub database_url: String,
    /// Existing `llm-access` admin API base URL.
    pub admin_base_url: String,
    /// Optional existing admin API token.
    pub admin_token: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::ModelProfilePatch;

    #[test]
    fn model_profile_patch_distinguishes_omitted_null_and_value_api_keys() {
        let omitted: ModelProfilePatch = serde_json::from_str("{}").expect("omitted API key");
        let cleared: ModelProfilePatch =
            serde_json::from_str(r#"{"api_key":null}"#).expect("null API key");
        let replaced: ModelProfilePatch =
            serde_json::from_str(r#"{"api_key":"secret"}"#).expect("manual API key");

        assert_eq!(omitted.api_key, None);
        assert_eq!(cleared.api_key, Some(None));
        assert_eq!(replaced.api_key, Some(Some("secret".to_string())));
    }
}
