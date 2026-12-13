//! Model adapters used by the review worker.
//!
//! [`AiReviewModel`] is the provider-agnostic seam the worker depends on. The
//! only implementation, [`RigModelAdapter`], talks to OpenAI-compatible and
//! Anthropic endpoints through `rig`. Everything `rig`-specific lives in two
//! child modules so this file stays a clean description of the contract:
//!
//! - [`rig_agent`] — the review/completion agent loops (the two-tool +
//!   `Required` + timeout + salvage pattern), shared across providers.
//! - [`rig_tools`] — the `unban_session` / `keep_banned_session` tools and the
//!   outcome slot that carries a decision back out of a `rig` tool call.

mod rig_agent;
mod rig_tools;

use std::{error::Error, fmt};

use anyhow::Context;

use reqwest::header;
use serde::{Deserialize, Serialize};

use crate::{
    actions::AdminClient,
    config::{ModelProfile, ModelProvider},
    prompt::{KeywordCandidate, ReviewDecisionKind},
};

/// Small completion probe used before an operator trusts a model profile
/// (fallback default; the live value is configurable in the DB).
pub const MODEL_PROFILE_COMPLETION_PROBE_PROMPT: &str = crate::prompt::COMPLETION_PROBE_DEFAULT;

/// Result returned by a plain completion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelCompletion {
    /// Raw assistant text.
    pub raw_text: String,
}

/// Context passed to one scoped model review.
///
/// The rig tools may only act on this exact `banned_session_id` / `hit_key`;
/// mismatched tool arguments are rejected (see [`rig_tools`]).
#[derive(Debug, Clone)]
pub struct ReviewToolContext {
    /// Moderation banned-session row id this model turn may operate on.
    pub banned_session_id: i64,
    /// Public hit key this model turn may operate on.
    pub hit_key: String,
    /// Operator-configured system/preamble prompt for this review.
    pub system_prompt: String,
    /// Deterministic reason why this review is not allowed to auto-unban.
    ///
    /// The model may still keep the hit banned, but the unban tool must reject
    /// the action so high-risk classes cannot be released by prompt framing.
    pub unban_veto_reason: Option<String>,
    /// Existing admin API client used by the rig tools.
    pub admin_client: AdminClient,
}

/// Outcome captured from the rig tool that performed the real moderation write.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReviewToolOutcome {
    /// Final decision.
    pub decision: ReviewDecisionKind,
    /// Model confidence from 0 to 1.
    pub confidence: f64,
    /// Short decision reason.
    pub reason: String,
    /// Safe operator-facing summary.
    pub safe_review_summary: String,
    /// Keyword candidates for manual import.
    pub keyword_candidates: Vec<KeywordCandidate>,
    /// Human-readable action summary.
    pub action_summary: String,
}

/// Result returned by a tool-calling model review.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ModelReviewCompletion {
    /// Final assistant text after the rig tool loop (audit only).
    pub raw_text: String,
    /// Applied moderation outcome — the load-bearing value.
    pub outcome: ReviewToolOutcome,
}

/// The provider returned assistant text but did not execute a review action.
#[derive(Debug, Clone)]
pub struct ModelRespondedWithoutAction {
    raw_text: String,
}

impl ModelRespondedWithoutAction {
    pub(crate) fn new(raw_text: String) -> Self {
        Self {
            raw_text,
        }
    }

    /// Raw assistant text returned by the model.
    pub fn raw_text(&self) -> &str {
        &self.raw_text
    }
}

impl fmt::Display for ModelRespondedWithoutAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "model returned a review response without calling an action tool")
    }
}

impl Error for ModelRespondedWithoutAction {}

/// Provider-agnostic model adapter.
#[llm_access_erased::erased(AiReviewModel)]
pub trait NativeAiReviewModel: Send + Sync {
    /// Complete one plain prompt (used by the profile readiness probe).
    fn complete(
        &self,
        profile: &ModelProfile,
        prompt: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<ModelCompletion>> + Send;

    /// List model ids when the provider supports it.
    fn list_models(
        &self,
        profile: &ModelProfile,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<String>>> + Send;

    /// Run one review as a rig agent that must call an action tool.
    fn review_with_tools(
        &self,
        profile: &ModelProfile,
        prompt: &str,
        context: ReviewToolContext,
    ) -> impl std::future::Future<Output = anyhow::Result<ModelReviewCompletion>> + Send;
}

/// Rig-backed model adapter.
#[derive(Debug, Clone, Default)]
pub struct RigModelAdapter;


impl crate::model::NativeAiReviewModel for RigModelAdapter {
    async fn complete(
        &self,
        profile: &ModelProfile,
        prompt: &str,
    ) -> anyhow::Result<ModelCompletion> {
        let system = crate::prompt::moderation_review_system_prompt();
        let raw_text = match profile.provider {
            ModelProvider::OpenaiCompatible => {
                rig_agent::complete_openai_compatible(profile, system, prompt).await?
            },
            ModelProvider::Anthropic => {
                rig_agent::complete_anthropic(profile, system, prompt).await?
            },
        };
        Ok(ModelCompletion {
            raw_text,
        })
    }

    async fn list_models(&self, profile: &ModelProfile) -> anyhow::Result<Vec<String>> {
        match profile.provider {
            ModelProvider::OpenaiCompatible => list_openai_compatible_models(profile).await,
            // Anthropic has no list endpoint, so echo the configured model id.
            ModelProvider::Anthropic => Ok(vec![profile.model.clone()]),
        }
    }

    async fn review_with_tools(
        &self,
        profile: &ModelProfile,
        prompt: &str,
        context: ReviewToolContext,
    ) -> anyhow::Result<ModelReviewCompletion> {
        match profile.provider {
            ModelProvider::OpenaiCompatible => {
                rig_agent::review_openai_compatible(profile, prompt, context).await
            },
            ModelProvider::Anthropic => rig_agent::review_anthropic(profile, prompt, context).await,
        }
    }
}

/// Run one plain completion with a caller-supplied system preamble (used by AI
/// keyword extraction, which needs a different system prompt than review).
pub async fn extract_text(
    profile: &ModelProfile,
    system_prompt: &str,
    user_prompt: &str,
) -> anyhow::Result<String> {
    match profile.provider {
        ModelProvider::OpenaiCompatible => {
            rig_agent::complete_openai_compatible(profile, system_prompt, user_prompt).await
        },
        ModelProvider::Anthropic => {
            rig_agent::complete_anthropic(profile, system_prompt, user_prompt).await
        },
    }
}

async fn list_openai_compatible_models(profile: &ModelProfile) -> anyhow::Result<Vec<String>> {
    let api_key = profile_api_key(profile)?;
    let url = format!("{}/models", profile.base_url.trim_end_matches('/'));
    let response = reqwest::Client::new()
        .get(url)
        .header(header::AUTHORIZATION, format!("Bearer {api_key}"))
        .send()
        .await
        .context("send openai-compatible model list request")?;
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    if !status.is_success() {
        anyhow::bail!("model list failed ({status}): {body}");
    }
    let parsed: OpenAiModelsResponse =
        serde_json::from_str(&body).context("parse openai-compatible models response")?;
    Ok(parsed.data.into_iter().map(|model| model.id).collect())
}

/// Resolve the provider API key from a manual value, then the configured env
/// var, or a placeholder for local endpoints that ignore auth.
fn profile_api_key(profile: &ModelProfile) -> anyhow::Result<String> {
    if let Some(api_key) = profile
        .api_key
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        return Ok(api_key.to_string());
    }
    let env_name = profile.api_key_env.trim();
    if env_name.is_empty() {
        return Ok("unused".to_string());
    }
    std::env::var(env_name)
        .with_context(|| format!("model API key env `{env_name}` is not set"))
        .map(|value| value.trim().to_string())
        .map(|value| if value.is_empty() { "unused".to_string() } else { value })
}

#[derive(Debug, Deserialize)]
struct OpenAiModelsResponse {
    data: Vec<OpenAiModel>,
}

#[derive(Debug, Deserialize)]
struct OpenAiModel {
    id: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profile_api_key_prefers_manual_key_without_reading_env() {
        let profile = ModelProfile {
            id: 1,
            name: "manual".to_string(),
            provider: ModelProvider::OpenaiCompatible,
            base_url: "http://127.0.0.1:8045/v1".to_string(),
            model: "test-model".to_string(),
            api_key_env: "AI_REVIEW_TEST_ENV_MUST_NOT_EXIST".to_string(),
            api_key: Some(" manual-secret ".to_string()),
            has_api_key: true,
            temperature: Some(0.0),
            max_tokens: Some(1024),
            timeout_ms: 120_000,
            is_default: false,
            disabled: false,
            last_test_status: None,
            last_test_latency_ms: None,
            last_test_error: None,
            last_tested_at_ms: None,
            created_at_ms: 1,
            updated_at_ms: 1,
        };

        assert_eq!(profile_api_key(&profile).expect("manual key should resolve"), "manual-secret");
    }
}
