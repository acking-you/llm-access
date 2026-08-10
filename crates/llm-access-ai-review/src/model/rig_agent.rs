//! The provider-agnostic `rig` agent driver.
//!
//! ## How one review works
//!
//! The agent is handed exactly two tools — `unban_session` and
//! `keep_banned_session` — with `tool_choice = Required`. Because those are the
//! only tools, "forced to call a tool" is equivalent to "forced to decide": the
//! tool the model picks *is* the decision, and that tool's side effect (an
//! `AdminClient::review_session` write) is the moderation action itself.
//!
//! The decision does **not** come back through the model's text. `rig`'s tool
//! call cannot return a value to us, so the tool records its result into
//! [`ReviewToolState`]'s outcome slot and we read it back with `take_outcome`.
//! `raw_text` is only the model's wrap-up prose, kept for the audit log.
//!
//! `max_turns(2)`: turn 1 is the forced tool call (the write); turn 2 lets the
//! model emit that short wrap-up. One turn would forbid any post-tool text.
//!
//! Salvage: once the moderation write has landed (the slot is populated), any
//! later failure — a model error or our own timeout on the wrap-up turn — must
//! not roll it back or trigger a re-review, so [`finish_after_write`] returns
//! success anyway.
//!
//! Both providers differ only in how the client is built, so client
//! construction stays in the two thin `review_*` wrappers and the whole
//! Required/max_turns/timeout/salvage contract lives once in
//! [`run_review_agent`].

use std::time::Duration;

use anyhow::Context;
use rig_core::{
    agent::AgentBuilder,
    client::CompletionClient,
    completion::{CompletionModel, Prompt},
    message::ToolChoice,
    providers::{anthropic, openai},
};

use super::{
    profile_api_key,
    rig_tools::{KeepBannedSessionTool, ReviewToolState, UnbanSessionTool},
    ModelRespondedWithoutAction, ModelReviewCompletion, ReviewToolContext,
};
use crate::config::ModelProfile;

/// Review one hit through an OpenAI Chat Completions-compatible endpoint.
pub(super) async fn review_openai_compatible(
    profile: &ModelProfile,
    prompt: &str,
    context: ReviewToolContext,
) -> anyhow::Result<ModelReviewCompletion> {
    let client = openai::CompletionsClient::builder()
        .api_key(profile_api_key(profile)?)
        .base_url(profile.base_url.trim_end_matches('/'))
        .build()
        .context("build rig openai-compatible client")?;
    run_review_agent(
        client.agent(profile.model.clone()),
        profile,
        prompt,
        context,
        "openai-compatible",
    )
    .await
}

/// Review one hit through an Anthropic Messages-compatible endpoint.
pub(super) async fn review_anthropic(
    profile: &ModelProfile,
    prompt: &str,
    context: ReviewToolContext,
) -> anyhow::Result<ModelReviewCompletion> {
    let client = anthropic::Client::builder()
        .api_key(profile_api_key(profile)?)
        .base_url(profile.base_url.trim_end_matches('/'))
        .build()
        .context("build rig anthropic client")?;
    run_review_agent(client.agent(profile.model.clone()), profile, prompt, context, "anthropic")
        .await
}

/// Drive the two-tool review agent to a decision. See the module docs for the
/// Required / `max_turns(2)` / salvage contract this function embodies.
async fn run_review_agent<M>(
    builder: AgentBuilder<M>,
    profile: &ModelProfile,
    prompt: &str,
    context: ReviewToolContext,
    provider_label: &str,
) -> anyhow::Result<ModelReviewCompletion>
where
    M: CompletionModel + 'static,
{
    let system_prompt = context.system_prompt.clone();
    let tool_state = ReviewToolState::new(context);
    let mut agent = builder
        .preamble(&system_prompt)
        // Required forces a tool call; with only these two tools available,
        // that is the decision (unban vs keep-banned == which tool is picked).
        .tool_choice(ToolChoice::Required)
        .tool(UnbanSessionTool::new(tool_state.clone()))
        .tool(KeepBannedSessionTool::new(tool_state.clone()));
    if let Some(temperature) = profile.temperature {
        agent = agent.temperature(temperature);
    }
    if let Some(max_tokens) = profile
        .max_tokens
        .and_then(|value| u64::try_from(value).ok())
    {
        agent = agent.max_tokens(max_tokens);
    }
    let agent = agent.build();
    let prompt = prompt.to_string();
    // Bound the whole agent loop by the profile timeout so a hung provider
    // cannot wedge the worker/loop forever. `PromptRequest` is `IntoFuture`,
    // so the async block hands `timeout` a real `Future`.
    let timeout = Duration::from_millis(profile.timeout_ms.max(1) as u64);
    let response = tokio::time::timeout(timeout, async move {
        agent.prompt(prompt).max_turns(2).extended_details().await
    })
    .await;
    match response {
        Ok(Ok(response)) => {
            let Some(outcome) = tool_state.take_outcome() else {
                return Err(ModelRespondedWithoutAction::new(response.output).into());
            };
            Ok(ModelReviewCompletion {
                raw_text: response.output,
                outcome,
            })
        },
        Ok(Err(err)) => {
            finish_after_write(&tool_state, format!("rig {provider_label} review failed: {err}"))
        },
        // Timeout tradeoff: if the tool already committed its write before the
        // deadline, the slot is populated and `finish_after_write` salvages it.
        // The only unrecoverable window is a moderation write still in flight at
        // the exact deadline instant — dropping the future cancels it, so it is
        // recorded as failed even though the admin server may have applied it.
        // That is acceptable: the window is a single in-flight POST, and any hit
        // that stayed banned is simply re-reviewed and re-applied idempotently.
        Err(_elapsed) => finish_after_write(
            &tool_state,
            format!("rig {provider_label} review timed out after {}ms", profile.timeout_ms),
        ),
    }
}

/// Resolve a review after a wrap-up failure/timeout.
///
/// The moderation write already happened inside the tool call and is durable,
/// so if the outcome slot is populated we keep the applied decision; only a
/// genuine "never acted" case is an error.
fn finish_after_write(
    tool_state: &ReviewToolState,
    message: String,
) -> anyhow::Result<ModelReviewCompletion> {
    if let Some(outcome) = tool_state.take_outcome() {
        return Ok(ModelReviewCompletion {
            raw_text: format!("tool applied; {message}"),
            outcome,
        });
    }
    anyhow::bail!(message)
}

/// Send a plain (tool-less) completion with the given system preamble.
/// Used by the profile probe and by AI keyword extraction.
pub(super) async fn complete_openai_compatible(
    profile: &ModelProfile,
    system_prompt: &str,
    user_prompt: &str,
) -> anyhow::Result<String> {
    let client = openai::CompletionsClient::builder()
        .api_key(profile_api_key(profile)?)
        .base_url(profile.base_url.trim_end_matches('/'))
        .build()
        .context("build rig openai-compatible client")?;
    run_completion(
        client.agent(profile.model.clone()),
        profile,
        system_prompt,
        user_prompt,
        "openai-compatible",
    )
    .await
}

/// Send a plain (tool-less) completion with the given system preamble.
pub(super) async fn complete_anthropic(
    profile: &ModelProfile,
    system_prompt: &str,
    user_prompt: &str,
) -> anyhow::Result<String> {
    let client = anthropic::Client::builder()
        .api_key(profile_api_key(profile)?)
        .base_url(profile.base_url.trim_end_matches('/'))
        .build()
        .context("build rig anthropic client")?;
    run_completion(
        client.agent(profile.model.clone()),
        profile,
        system_prompt,
        user_prompt,
        "anthropic",
    )
    .await
}

/// Shared timeout-bounded completion driver.
async fn run_completion<M>(
    builder: AgentBuilder<M>,
    profile: &ModelProfile,
    system_prompt: &str,
    user_prompt: &str,
    provider_label: &str,
) -> anyhow::Result<String>
where
    M: CompletionModel + 'static,
{
    let mut agent = builder.preamble(system_prompt);
    if let Some(temperature) = profile.temperature {
        agent = agent.temperature(temperature);
    }
    if let Some(max_tokens) = profile
        .max_tokens
        .and_then(|value| u64::try_from(value).ok())
    {
        agent = agent.max_tokens(max_tokens);
    }
    let agent = agent.build();
    let prompt = user_prompt.to_string();
    let timeout = Duration::from_millis(profile.timeout_ms.max(1) as u64);
    match tokio::time::timeout(timeout, async move { agent.prompt(prompt).await }).await {
        Ok(Ok(text)) => Ok(text),
        Ok(Err(err)) => Err(anyhow::anyhow!("rig {provider_label} prompt failed: {err}")),
        Err(_elapsed) => {
            anyhow::bail!("rig {provider_label} prompt timed out after {}ms", profile.timeout_ms)
        },
    }
}
