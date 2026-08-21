//! Postgres persistence for model profiles, review runs, items, and events.

use std::{collections::HashMap, time::Duration};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx_core::{query::query, query_scalar::query_scalar, row::Row, sql_str::AssertSqlSafe};

fn safe_sql(sql: impl Into<String>) -> AssertSqlSafe<String> {
    AssertSqlSafe(sql.into())
}
use sqlx_postgres::{PgPool, PgPoolOptions, PgRow};

use crate::{
    config::{
        LoopSettingsPatch, ModelProfile, ModelProfilePatch, ModelProfileSnapshot, ModelProvider,
        NewModelProfile, ReviewLoopState,
    },
    prompt::ReviewDecision,
    time::now_ms,
};

fn ai_reviewed_item_predicate(alias: &str) -> String {
    format!(
        "({alias}.item_status = 'action_applied' OR NULLIF(btrim({alias}.raw_response), '') IS \
         NOT NULL)"
    )
}

/// One review run row.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReviewRun {
    /// Stable run id.
    pub id: String,
    /// Run status.
    pub status: String,
    /// Model profile id used at start.
    pub model_profile_id: Option<i64>,
    /// Immutable model profile snapshot used by the run.
    pub model_profile_snapshot: Value,
    /// Session status filter.
    pub filter_status: String,
    /// Search filter.
    pub filter_search: String,
    /// Requested limit.
    pub limit_rows: i64,
    /// Whether writes were disabled.
    pub dry_run: bool,
    /// Whether previously reviewed hits were reprocessed.
    pub rerun_reviewed: bool,
    /// Total sessions selected.
    pub total_sessions: i64,
    /// Reviewed sessions.
    pub reviewed_sessions: i64,
    /// Unbanned sessions.
    pub unbanned_sessions: i64,
    /// Kept-banned sessions.
    pub kept_banned_sessions: i64,
    /// Inserted keywords.
    pub keywords_inserted: i64,
    /// Failed items.
    pub failure_count: i64,
    /// Run-level error.
    pub error: Option<String>,
    /// Start timestamp.
    pub started_at_ms: Option<i64>,
    /// Completion timestamp.
    pub completed_at_ms: Option<i64>,
    /// Creation timestamp.
    pub created_at_ms: i64,
    /// Update timestamp.
    pub updated_at_ms: i64,
}

/// One review item row.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReviewItem {
    /// Stable item id.
    pub id: String,
    /// Parent run id.
    pub run_id: String,
    /// Moderation banned-session row id.
    pub banned_session_id: i64,
    /// Public hit key.
    pub hit_key: String,
    /// Runtime session key.
    pub session_key: String,
    /// Client session id.
    pub session_id: String,
    /// Matched keyword.
    pub matched_keyword: String,
    /// Stable review identity independent from `hit_key`.
    pub review_fingerprint: String,
    /// Item status.
    pub item_status: String,
    /// Parsed decision.
    pub decision: Option<String>,
    /// Parsed confidence.
    pub confidence: Option<f64>,
    /// Review packet JSON.
    pub review_packet: Value,
    /// Prompt sent to model.
    pub prompt: String,
    /// Raw model response.
    pub raw_response: String,
    /// Parsed response JSON.
    pub parsed_response: Value,
    /// Suggested keywords JSON.
    pub suggested_keywords: Value,
    /// Inserted keywords JSON.
    pub inserted_keywords: Value,
    /// Action status.
    pub action_status: Option<String>,
    /// Action summary.
    pub action_summary: Option<String>,
    /// Error.
    pub error: Option<String>,
    /// Rollback status, if an operator reverted the AI action.
    pub rollback_status: Option<String>,
    /// Rollback note.
    pub rollback_note: Option<String>,
    /// Rollback timestamp.
    pub rolled_back_at_ms: Option<i64>,
    /// Creation timestamp.
    pub created_at_ms: i64,
    /// Update timestamp.
    pub updated_at_ms: i64,
}

/// One review item row without the heavy packet / prompt / raw-response
/// payloads.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReviewItemSummary {
    /// Stable item id.
    pub id: String,
    /// Parent run id.
    pub run_id: String,
    /// Moderation banned-session row id.
    pub banned_session_id: i64,
    /// Public hit key.
    pub hit_key: String,
    /// Runtime session key.
    pub session_key: String,
    /// Client session id.
    pub session_id: String,
    /// Matched keyword.
    pub matched_keyword: String,
    /// Stable review identity independent from `hit_key`.
    pub review_fingerprint: String,
    /// Item status.
    pub item_status: String,
    /// Parsed decision.
    pub decision: Option<String>,
    /// Parsed confidence.
    pub confidence: Option<f64>,
    /// Matched categories from the review packet.
    pub matched_categories: Vec<String>,
    /// Matched context from the review packet.
    pub matched_context: String,
    /// Packet construction mode.
    pub packet_mode: String,
    /// Explicit packet-compaction reason, if any.
    pub truncation_reason: Option<String>,
    /// Original extracted request-text length before compaction.
    pub original_review_text_chars: Option<i64>,
    /// Review-text length kept in the packet.
    pub kept_review_text_chars: Option<i64>,
    /// Omitted request-preview hints.
    pub omitted_preview_items: Vec<String>,
    /// Parsed response JSON.
    pub parsed_response: Value,
    /// Suggested keywords JSON.
    pub suggested_keywords: Value,
    /// Inserted keywords JSON.
    pub inserted_keywords: Value,
    /// Action status.
    pub action_status: Option<String>,
    /// Action summary.
    pub action_summary: Option<String>,
    /// Error.
    pub error: Option<String>,
    /// Rollback status, if an operator reverted the AI action.
    pub rollback_status: Option<String>,
    /// Rollback note.
    pub rollback_note: Option<String>,
    /// Rollback timestamp.
    pub rolled_back_at_ms: Option<i64>,
    /// Creation timestamp.
    pub created_at_ms: i64,
    /// Update timestamp.
    pub updated_at_ms: i64,
}

/// One review event row.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReviewEvent {
    /// Monotonic event id.
    pub id: i64,
    /// Parent run id.
    pub run_id: String,
    /// Optional item id.
    pub item_id: Option<String>,
    /// Event type.
    pub event_type: String,
    /// Event level.
    pub level: String,
    /// Event message.
    pub message: String,
    /// Event payload.
    pub payload: Value,
    /// Creation timestamp.
    pub created_at_ms: i64,
}

/// One operator-configurable prompt.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReviewPrompt {
    /// Stable database id.
    pub id: i64,
    /// Prompt slot key (e.g. `review_system`).
    pub slot: String,
    /// Operator-facing name.
    pub name: String,
    /// Short description of what the prompt controls.
    pub description: String,
    /// Prompt content.
    pub content: String,
    /// Who last updated the prompt (`default` when unedited).
    pub updated_by: String,
    /// Creation timestamp.
    pub created_at_ms: i64,
    /// Update timestamp.
    pub updated_at_ms: i64,
}

/// A banned session enriched with its latest AI-review verdict (if any), for
/// the console's session browser.
#[derive(Debug, Clone, Serialize)]
pub struct ReviewedSessionRow {
    /// Banned session row id.
    pub id: i64,
    /// Public hit key.
    pub hit_key: String,
    /// Runtime session key.
    pub session_key: String,
    /// Provider family.
    pub provider: String,
    /// API key display name.
    pub key_name: String,
    /// Client session id.
    pub session_id: String,
    /// Matched keyword.
    pub matched_keyword: String,
    /// Matched category codes.
    pub matched_categories: Vec<String>,
    /// Session-independent content group key (empty when ungrouped).
    pub content_group_key: String,
    /// Ban status (`banned` / `unbanned`).
    pub status: String,
    /// Ban timestamp.
    pub banned_at_ms: i64,
    /// Latest moderation review timestamp (AI or human), if any.
    pub reviewed_at_ms: Option<i64>,
    /// Latest moderation review note (AI notes start with `ai-review`).
    pub review_note: Option<String>,
    /// Whether a human (non-AI) has reviewed this session.
    pub human_reviewed: bool,
    /// Latest AI-review decision (`unban` / `keep_banned`), if AI-reviewed.
    pub review_decision: Option<String>,
    /// Latest AI-review item status, if AI-reviewed.
    pub review_status: Option<String>,
    /// Whether the latest AI review was rolled back.
    pub review_rolled_back: bool,
    /// Timestamp of the latest AI review, if any.
    pub review_at_ms: Option<i64>,
}

/// One content group (banned sessions clustered by identical normalized
/// dialogue) for the console's group-first browser.
#[derive(Debug, Clone, Serialize)]
pub struct SessionGroupRow {
    /// Effective group key: the content key, or `session:<id>` for singletons.
    pub group_key: String,
    /// Real content group key (empty for ungrouped singletons).
    pub content_group_key: String,
    /// Row id of the most-recently-banned representative member.
    pub representative_id: i64,
    /// Total member sessions in this group.
    pub member_count: i64,
    /// Members still banned.
    pub banned_count: i64,
    /// Most recent member ban timestamp.
    pub latest_banned_at_ms: i64,
    /// Oldest member ban timestamp.
    pub earliest_banned_at_ms: i64,
    /// Representative matched keyword.
    pub matched_keyword: String,
    /// Representative matched category codes.
    pub matched_categories: Vec<String>,
    /// Representative client session id.
    pub session_id: String,
    /// Representative provider family.
    pub provider: String,
    /// Whether any member has an AI review.
    pub ai_reviewed: bool,
    /// Whether any member has a human review.
    pub human_reviewed: bool,
    /// Latest AI decision across the group (`unban` / `keep_banned`), if any.
    pub ai_decision: Option<String>,
}

/// Aggregated AI-review history for one stable review fingerprint, used to
/// decide whether a banned session still needs review.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FingerprintReviewState {
    /// Latest applied, non-rolled-back decision (`unban` / `keep_banned`), if
    /// any.
    pub terminal_decision: Option<String>,
    /// Number of failed review attempts (model or action failures).
    pub fail_count: i64,
    /// Timestamp of the most recent failed attempt, if any.
    pub last_failed_at_ms: Option<i64>,
}

/// User-facing reason why a profile cannot be deleted.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DeleteModelProfileRejection {
    /// The profile is the configured default.
    #[error("default model profile cannot be deleted")]
    DefaultProfile,
    /// The loop is pinned to this profile.
    #[error("active model profile cannot be deleted")]
    ActiveProfile,
}

pub(crate) struct NewReviewItem<'a> {
    pub(crate) run_id: &'a str,
    pub(crate) banned_session_id: i64,
    pub(crate) hit_key: &'a str,
    pub(crate) session_key: &'a str,
    pub(crate) session_id: &'a str,
    pub(crate) matched_keyword: &'a str,
    pub(crate) review_fingerprint: &'a str,
    pub(crate) review_packet: &'a Value,
    pub(crate) prompt: &'a str,
}

/// Postgres store for AI review state.
#[derive(Clone)]
pub struct AiReviewStore {
    pool: PgPool,
}

impl AiReviewStore {
    /// Connect and run pending `llm-access` migrations.
    pub async fn connect(database_url: &str) -> anyhow::Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .acquire_timeout(Duration::from_secs(5))
            .connect(database_url)
            .await
            .context("connect ai review postgres")?;
        llm_access_migrations::run_postgres_migrations(&pool).await?;
        let store = Self {
            pool,
        };
        store.seed_default_prompts().await?;
        Ok(store)
    }

    /// Seed the built-in default prompts.
    ///
    /// Rows never edited by an operator (`updated_by = 'default'`) are
    /// refreshed to the latest built-in content on every connect, so
    /// default-prompt improvements ship automatically; operator-customized
    /// rows are left untouched.
    async fn seed_default_prompts(&self) -> anyhow::Result<()> {
        let now = now_ms();
        for prompt in crate::prompt::default_prompts() {
            query(
                "INSERT INTO llm_moderation_ai_review_prompts (
                    slot, name, description, content, updated_by, created_at_ms, updated_at_ms
                 )
                 VALUES ($1, $2, $3, $4, 'default', $5, $5)
                 ON CONFLICT (slot) DO UPDATE
                    SET name = EXCLUDED.name,
                        description = EXCLUDED.description,
                        content = EXCLUDED.content,
                        updated_at_ms = EXCLUDED.updated_at_ms
                    WHERE llm_moderation_ai_review_prompts.updated_by = 'default'",
            )
            .bind(prompt.slot)
            .bind(prompt.name)
            .bind(prompt.description)
            .bind(prompt.content)
            .bind(now)
            .execute(&self.pool)
            .await
            .context("seed default ai review prompt")?;
        }
        Ok(())
    }

    /// Verify that the control database is reachable.
    pub async fn health_check(&self) -> anyhow::Result<()> {
        query_scalar::<_, i32>("SELECT 1")
            .fetch_one(&self.pool)
            .await
            .context("check ai review postgres health")?;
        Ok(())
    }

    /// List all configurable prompts.
    pub async fn list_prompts(&self) -> anyhow::Result<Vec<ReviewPrompt>> {
        let rows = query(
            "SELECT id, slot, name, description, content, updated_by, created_at_ms, updated_at_ms
             FROM llm_moderation_ai_review_prompts
             ORDER BY id ASC",
        )
        .fetch_all(&self.pool)
        .await
        .context("list ai review prompts")?;
        rows.iter().map(prompt_from_row).collect()
    }

    /// Return a prompt's content by slot, or `default` if unset/blank.
    pub async fn prompt_content(&self, slot: &str, default: &str) -> anyhow::Result<String> {
        let content: Option<String> =
            query_scalar("SELECT content FROM llm_moderation_ai_review_prompts WHERE slot = $1")
                .bind(slot)
                .fetch_optional(&self.pool)
                .await
                .context("load ai review prompt content")?;
        Ok(content
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| default.to_string()))
    }

    /// Update a prompt's content by slot.
    pub async fn update_prompt(
        &self,
        slot: &str,
        content: &str,
        updated_by: &str,
    ) -> anyhow::Result<Option<ReviewPrompt>> {
        let row = query(
            "UPDATE llm_moderation_ai_review_prompts
             SET content = $2, updated_by = $3, updated_at_ms = $4
             WHERE slot = $1
             RETURNING id, slot, name, description, content, updated_by, created_at_ms,
                       updated_at_ms",
        )
        .bind(slot)
        .bind(content)
        .bind(updated_by)
        .bind(now_ms())
        .fetch_optional(&self.pool)
        .await
        .context("update ai review prompt")?;
        row.as_ref().map(prompt_from_row).transpose()
    }

    /// List model profiles.
    pub async fn list_model_profiles(&self) -> anyhow::Result<Vec<ModelProfile>> {
        let rows = query(
            "SELECT id, name, provider, base_url, model, api_key_env, NULL::TEXT AS api_key,
                    (NULLIF(BTRIM(api_key), '') IS NOT NULL) AS has_api_key, temperature, \
             max_tokens,
                    timeout_ms, is_default, disabled, last_test_status, last_test_latency_ms,
                    last_test_error, last_tested_at_ms, created_at_ms, updated_at_ms
             FROM llm_moderation_ai_review_model_profiles
             ORDER BY is_default DESC, id ASC",
        )
        .fetch_all(&self.pool)
        .await
        .context("list ai review model profiles")?;
        rows.iter().map(profile_from_row).collect()
    }

    /// Load one model profile.
    pub async fn get_model_profile(&self, id: i64) -> anyhow::Result<Option<ModelProfile>> {
        let row = query(
            "SELECT id, name, provider, base_url, model, api_key_env, api_key,
                    (NULLIF(BTRIM(api_key), '') IS NOT NULL) AS has_api_key, temperature, \
             max_tokens,
                    timeout_ms, is_default, disabled, last_test_status, last_test_latency_ms,
                    last_test_error, last_tested_at_ms, created_at_ms, updated_at_ms
             FROM llm_moderation_ai_review_model_profiles
             WHERE id = $1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .context("load ai review model profile")?;
        row.as_ref().map(profile_from_row).transpose()
    }

    /// Load the active default model profile.
    pub async fn default_model_profile(&self) -> anyhow::Result<ModelProfile> {
        let row = query(
            "SELECT id, name, provider, base_url, model, api_key_env, api_key,
                    (NULLIF(BTRIM(api_key), '') IS NOT NULL) AS has_api_key, temperature, \
             max_tokens,
                    timeout_ms, is_default, disabled, last_test_status, last_test_latency_ms,
                    last_test_error, last_tested_at_ms, created_at_ms, updated_at_ms
             FROM llm_moderation_ai_review_model_profiles
             WHERE is_default = TRUE AND disabled = FALSE
             ORDER BY id ASC
             LIMIT 1",
        )
        .fetch_one(&self.pool)
        .await
        .context("load default ai review model profile")?;
        profile_from_row(&row)
    }

    /// Insert a model profile.
    pub async fn create_model_profile(
        &self,
        new_profile: NewModelProfile,
    ) -> anyhow::Result<ModelProfile> {
        if new_profile.is_default {
            self.clear_default_profiles().await?;
        }
        let disabled = if new_profile.is_default { false } else { new_profile.disabled };
        let api_key = normalize_api_key(new_profile.api_key);
        let now = now_ms();
        let row = query(
            "INSERT INTO llm_moderation_ai_review_model_profiles (
                name, provider, base_url, model, api_key_env, api_key, temperature, max_tokens,
                timeout_ms, is_default, disabled, created_at_ms, updated_at_ms
             )
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $12)
             RETURNING id, name, provider, base_url, model, api_key_env, api_key,
                       (NULLIF(BTRIM(api_key), '') IS NOT NULL) AS has_api_key, temperature, \
             max_tokens,
                       timeout_ms, is_default, disabled, last_test_status, last_test_latency_ms,
                       last_test_error, last_tested_at_ms, created_at_ms, updated_at_ms",
        )
        .bind(new_profile.name.trim())
        .bind(new_profile.provider.as_str())
        .bind(new_profile.base_url.trim())
        .bind(new_profile.model.trim())
        .bind(new_profile.api_key_env.trim())
        .bind(api_key)
        .bind(new_profile.temperature)
        .bind(new_profile.max_tokens)
        .bind(new_profile.timeout_ms)
        .bind(new_profile.is_default)
        .bind(disabled)
        .bind(now)
        .fetch_one(&self.pool)
        .await
        .context("create ai review model profile")?;
        profile_from_row(&row)
    }

    /// Patch a model profile.
    pub async fn patch_model_profile(
        &self,
        id: i64,
        patch: ModelProfilePatch,
    ) -> anyhow::Result<Option<ModelProfile>> {
        let Some(mut current) = self.get_model_profile(id).await? else {
            return Ok(None);
        };
        if let Some(name) = patch.name {
            current.name = name;
        }
        if let Some(provider) = patch.provider {
            current.provider = provider;
        }
        if let Some(base_url) = patch.base_url {
            current.base_url = base_url;
        }
        if let Some(model) = patch.model {
            current.model = model;
        }
        if let Some(api_key_env) = patch.api_key_env {
            current.api_key_env = api_key_env;
        }
        if let Some(api_key) = patch.api_key {
            current.api_key = normalize_api_key(api_key);
            current.has_api_key = current.api_key.is_some();
        }
        if let Some(temperature) = patch.temperature {
            current.temperature = temperature;
        }
        if let Some(max_tokens) = patch.max_tokens {
            current.max_tokens = max_tokens;
        }
        if let Some(timeout_ms) = patch.timeout_ms {
            current.timeout_ms = timeout_ms;
        }
        if let Some(disabled) = patch.disabled {
            current.disabled = disabled;
        }
        if let Some(is_default) = patch.is_default {
            current.is_default = is_default;
        }
        if current.is_default {
            current.disabled = false;
        }
        if current.is_default {
            self.clear_default_profiles().await?;
        }
        let now = now_ms();
        let row = query(
            "UPDATE llm_moderation_ai_review_model_profiles
             SET name = $2, provider = $3, base_url = $4, model = $5, api_key_env = $6,
                 api_key = $7, temperature = $8, max_tokens = $9, timeout_ms = $10,
                 is_default = $11, disabled = $12, updated_at_ms = $13
             WHERE id = $1
             RETURNING id, name, provider, base_url, model, api_key_env, api_key,
                       (NULLIF(BTRIM(api_key), '') IS NOT NULL) AS has_api_key, temperature, \
             max_tokens,
                       timeout_ms, is_default, disabled, last_test_status, last_test_latency_ms,
                       last_test_error, last_tested_at_ms, created_at_ms, updated_at_ms",
        )
        .bind(id)
        .bind(current.name.trim())
        .bind(current.provider.as_str())
        .bind(current.base_url.trim())
        .bind(current.model.trim())
        .bind(current.api_key_env.trim())
        .bind(current.api_key.as_deref())
        .bind(current.temperature)
        .bind(current.max_tokens)
        .bind(current.timeout_ms)
        .bind(current.is_default)
        .bind(current.disabled)
        .bind(now)
        .fetch_one(&self.pool)
        .await
        .context("patch ai review model profile")?;
        Ok(Some(profile_from_row(&row)?))
    }

    /// Delete a model profile when it is not the default or active profile.
    pub async fn delete_model_profile(
        &self,
        id: i64,
    ) -> anyhow::Result<Result<Option<ModelProfile>, DeleteModelProfileRejection>> {
        let Some(profile) = self.get_model_profile(id).await? else {
            return Ok(Ok(None));
        };
        let active_profile_id = self.get_loop_state().await?.active_profile_id;
        if let Err(rejection) = can_delete_model_profile(&profile, active_profile_id) {
            return Ok(Err(rejection));
        }
        let row = query(
            "DELETE FROM llm_moderation_ai_review_model_profiles
             WHERE id = $1
             RETURNING id, name, provider, base_url, model, api_key_env, api_key,
                       (NULLIF(BTRIM(api_key), '') IS NOT NULL) AS has_api_key, temperature, \
             max_tokens,
                       timeout_ms, is_default, disabled, last_test_status, last_test_latency_ms,
                       last_test_error, last_tested_at_ms, created_at_ms, updated_at_ms",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .context("delete ai review model profile")?;
        Ok(Ok(row.as_ref().map(profile_from_row).transpose()?))
    }

    /// Update model-profile test status.
    pub async fn record_model_profile_test(
        &self,
        id: i64,
        status: &str,
        latency_ms: Option<i64>,
        error: Option<&str>,
    ) -> anyhow::Result<()> {
        let now = now_ms();
        query(
            "UPDATE llm_moderation_ai_review_model_profiles
             SET last_test_status = $2, last_test_latency_ms = $3, last_test_error = $4,
                 last_tested_at_ms = $5, updated_at_ms = $5
             WHERE id = $1",
        )
        .bind(id)
        .bind(status)
        .bind(latency_ms)
        .bind(error)
        .bind(now)
        .execute(&self.pool)
        .await
        .context("record ai review model profile test")?;
        Ok(())
    }

    async fn clear_default_profiles(&self) -> anyhow::Result<()> {
        query(
            "UPDATE llm_moderation_ai_review_model_profiles
             SET is_default = FALSE, updated_at_ms = $1
             WHERE is_default = TRUE",
        )
        .bind(now_ms())
        .execute(&self.pool)
        .await
        .context("clear default ai review model profiles")?;
        Ok(())
    }

    /// Load the singleton review loop state.
    pub async fn get_loop_state(&self) -> anyhow::Result<ReviewLoopState> {
        let row = query(
            "SELECT id, enabled, interval_seconds, batch_limit, active_profile_id,
                    current_run_id::text, last_run_id::text, last_tick_at_ms, next_tick_at_ms,
                    last_error, created_at_ms, updated_at_ms
             FROM llm_moderation_ai_review_loop_state
             WHERE id = 1",
        )
        .fetch_one(&self.pool)
        .await
        .context("load ai review loop state")?;
        loop_state_from_row(&row)
    }

    /// Patch the singleton review loop state.
    pub async fn patch_loop_state(
        &self,
        patch: LoopSettingsPatch,
    ) -> anyhow::Result<ReviewLoopState> {
        let current = self.get_loop_state().await?;
        let interval_seconds = patch
            .interval_seconds
            .unwrap_or(current.interval_seconds)
            .clamp(5, 3600);
        let batch_limit = patch
            .batch_limit
            .unwrap_or(current.batch_limit)
            .clamp(1, 200);
        let active_profile_id = patch.active_profile_id.unwrap_or(current.active_profile_id);
        let now = now_ms();
        let row = query(
            "UPDATE llm_moderation_ai_review_loop_state
             SET enabled = $2,
                 interval_seconds = $3,
                 batch_limit = $4,
                 active_profile_id = $5,
                 updated_at_ms = $6
             WHERE id = 1
             RETURNING id, enabled, interval_seconds, batch_limit, active_profile_id,
                       current_run_id::text, last_run_id::text, last_tick_at_ms, next_tick_at_ms,
                       last_error, created_at_ms, updated_at_ms",
        )
        .bind(1_i64)
        .bind(patch.enabled.unwrap_or(current.enabled))
        .bind(interval_seconds)
        .bind(batch_limit)
        .bind(active_profile_id)
        .bind(now)
        .fetch_one(&self.pool)
        .await
        .context("patch ai review loop state")?;
        loop_state_from_row(&row)
    }

    /// Record loop tick timing and the current run reference.
    pub async fn record_loop_tick(
        &self,
        current_run_id: Option<&str>,
        last_run_id: Option<&str>,
        next_tick_at_ms: Option<i64>,
        last_error: Option<&str>,
    ) -> anyhow::Result<ReviewLoopState> {
        let now = now_ms();
        let row = query(
            "UPDATE llm_moderation_ai_review_loop_state
             SET current_run_id = $2::uuid,
                 last_run_id = COALESCE($3::uuid, last_run_id),
                 last_tick_at_ms = $4,
                 next_tick_at_ms = $5,
                 last_error = $6,
                 updated_at_ms = $4
             WHERE id = 1
             RETURNING id, enabled, interval_seconds, batch_limit, active_profile_id,
                       current_run_id::text, last_run_id::text, last_tick_at_ms, next_tick_at_ms,
                       last_error, created_at_ms, updated_at_ms",
        )
        .bind(1_i64)
        .bind(current_run_id)
        .bind(last_run_id)
        .bind(now)
        .bind(next_tick_at_ms)
        .bind(last_error)
        .fetch_one(&self.pool)
        .await
        .context("record ai review loop tick")?;
        loop_state_from_row(&row)
    }

    /// Create a running review run.
    pub async fn create_run(
        &self,
        request: &crate::config::RunRequest,
        profile: &ModelProfile,
    ) -> anyhow::Result<ReviewRun> {
        let run_id = uuid::Uuid::new_v4().to_string();
        let snapshot = ModelProfileSnapshot::from(profile);
        let snapshot_json = serde_json::to_string(&snapshot)?;
        let now = now_ms();
        query(
            "INSERT INTO llm_moderation_ai_review_runs (
                id, status, model_profile_id, model_profile_snapshot_json, filter_status,
                filter_search, limit_rows, dry_run, rerun_reviewed, started_at_ms,
                created_at_ms, updated_at_ms
             )
             VALUES (
                $1::uuid, 'running', $2, $3::jsonb, $4, $5, $6, $7, $8, $9, $9, $9
             )",
        )
        .bind(&run_id)
        .bind(profile.id)
        .bind(snapshot_json)
        .bind(&request.status)
        .bind(&request.search)
        .bind(request.limit.min(i64::MAX as usize) as i64)
        .bind(request.dry_run)
        .bind(request.rerun_reviewed)
        .bind(now)
        .execute(&self.pool)
        .await
        .context("create ai review run")?;
        self.get_run(&run_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("created review run was not found"))
    }

    /// List recent review runs.
    pub async fn list_runs(&self, limit: usize) -> anyhow::Result<Vec<ReviewRun>> {
        let rows = query(safe_sql(format!(
            "SELECT {} FROM llm_moderation_ai_review_runs
             ORDER BY created_at_ms DESC, id DESC
             LIMIT $1",
            RUN_COLUMNS
        )))
        .bind(limit.min(i64::MAX as usize) as i64)
        .fetch_all(&self.pool)
        .await
        .context("list ai review runs")?;
        rows.iter().map(run_from_row).collect()
    }

    /// Load one run.
    pub async fn get_run(&self, id: &str) -> anyhow::Result<Option<ReviewRun>> {
        let rows = query(safe_sql(format!(
            "SELECT {} FROM llm_moderation_ai_review_runs WHERE id = $1::uuid",
            RUN_COLUMNS
        )))
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .context("load ai review run")?;
        rows.as_ref().map(run_from_row).transpose()
    }

    /// Mark a run as completed, failed, or cancelled.
    pub async fn finish_run(
        &self,
        id: &str,
        status: &str,
        error: Option<&str>,
    ) -> anyhow::Result<()> {
        let now = now_ms();
        query(
            "UPDATE llm_moderation_ai_review_runs
             SET status = $2, error = $3, completed_at_ms = $4, updated_at_ms = $4
             WHERE id = $1::uuid",
        )
        .bind(id)
        .bind(status)
        .bind(error)
        .bind(now)
        .execute(&self.pool)
        .await
        .context("finish ai review run")?;
        Ok(())
    }

    /// Cancel a run record.
    pub async fn cancel_run(&self, id: &str) -> anyhow::Result<()> {
        self.finish_run(id, "cancelled", Some("cancelled by operator"))
            .await
    }

    /// Return true when an operator has cancelled this run.
    pub async fn is_run_cancelled(&self, id: &str) -> anyhow::Result<bool> {
        let status: Option<String> =
            query_scalar("SELECT status FROM llm_moderation_ai_review_runs WHERE id = $1::uuid")
                .bind(id)
                .fetch_optional(&self.pool)
                .await
                .context("load ai review run status")?;
        Ok(status.as_deref() == Some("cancelled"))
    }

    /// Increment run progress counters.
    pub async fn increment_run_counter(&self, id: &str, counter: RunCounter) -> anyhow::Result<()> {
        let column = counter.column();
        let sql = format!(
            "UPDATE llm_moderation_ai_review_runs
             SET {column} = {column} + $2, updated_at_ms = $3
             WHERE id = $1::uuid"
        );
        query(safe_sql(sql))
            .bind(id)
            .bind(counter.amount())
            .bind(now_ms())
            .execute(&self.pool)
            .await
            .context("increment ai review run counter")?;
        Ok(())
    }

    /// Record how many sessions were selected for the run.
    pub async fn set_run_total(&self, id: &str, total: usize) -> anyhow::Result<()> {
        query(
            "UPDATE llm_moderation_ai_review_runs
             SET total_sessions = $2, updated_at_ms = $3
             WHERE id = $1::uuid",
        )
        .bind(id)
        .bind(total.min(i64::MAX as usize) as i64)
        .bind(now_ms())
        .execute(&self.pool)
        .await
        .context("set ai review run total")?;
        Ok(())
    }

    /// Aggregate AI-review history per content group (across all member
    /// sessions), so the worker can replay a group's prior decision onto a
    /// newly-banned sibling without another model call. Keyed by
    /// `content_group_key`; empty-key rows are excluded.
    pub async fn content_group_review_states(
        &self,
        group_keys: &[String],
    ) -> anyhow::Result<HashMap<String, FingerprintReviewState>> {
        if group_keys.is_empty() {
            return Ok(HashMap::new());
        }
        let rows = query(
            "SELECT s.content_group_key,
                    (array_agg(i.decision ORDER BY i.updated_at_ms DESC, i.id DESC)
                        FILTER (WHERE i.item_status = 'action_applied'
                                    AND i.decision IN ('unban', 'keep_banned')
                                    AND i.rolled_back_at_ms IS NULL))[1] AS terminal_decision,
                    count(*) FILTER (
                        WHERE i.item_status IN ('model_failed', 'action_failed')
                    ) AS fail_count,
                    max(i.updated_at_ms) FILTER (
                        WHERE i.item_status IN ('model_failed', 'action_failed')
                    ) AS last_failed_at
             FROM llm_moderation_ai_review_items i
             JOIN llm_moderation_banned_sessions s ON s.id = i.banned_session_id
             WHERE s.content_group_key <> ''
               AND s.content_group_key = ANY($1)
               AND s.keyword_set_hash NOT LIKE 'upstream-policy:%'
             GROUP BY s.content_group_key",
        )
        .bind(group_keys)
        .fetch_all(&self.pool)
        .await
        .context("load ai review content group states")?;
        let mut states = HashMap::with_capacity(rows.len());
        for row in &rows {
            let key: String = row.try_get("content_group_key")?;
            states.insert(key, FingerprintReviewState {
                terminal_decision: row.try_get("terminal_decision")?,
                fail_count: row.try_get("fail_count")?,
                last_failed_at_ms: row.try_get("last_failed_at")?,
            });
        }
        Ok(states)
    }

    /// Backfill `content_group_key` for local-keyword bans inserted before the
    /// column existed (the gate stores an empty default).
    /// Provider-authoritative policy bans remain ungrouped and outside
    /// automatic review. The key is computed from the captured request body
    /// with the same normalizer the gate uses, so new and backfilled rows
    /// group consistently. Empty-content rows get a per-row `session:<id>`
    /// sentinel so they are not rescanned every tick. Returns the number of
    /// rows updated.
    pub async fn backfill_content_group_keys(&self, limit: i64) -> anyhow::Result<u64> {
        // Newest-first, matching the review scan order (banned_at_ms DESC), so
        // that under a large unkeyed backlog the rows the scan reviews first are
        // the rows this bounded backfill keys first (else the newest bans would
        // be reviewed as ungrouped singletons before their key is filled in).
        let rows = query(
            "SELECT id, request_body_json
             FROM llm_moderation_banned_sessions
             WHERE content_group_key = ''
               AND keyword_set_hash NOT LIKE 'upstream-policy:%'
             ORDER BY banned_at_ms DESC, id DESC
             LIMIT $1",
        )
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .context("load sessions needing content group backfill")?;
        let mut updated: u64 = 0;
        for row in &rows {
            let id: i64 = row.try_get("id")?;
            let body: String = row.try_get("request_body_json")?;
            let key = crate::packet::content_group_key(&body);
            let stored = if key.is_empty() { format!("session:{id}") } else { key };
            query(
                "UPDATE llm_moderation_banned_sessions
                 SET content_group_key = $2
                 WHERE id = $1 AND content_group_key = ''",
            )
            .bind(id)
            .bind(&stored)
            .execute(&self.pool)
            .await
            .context("backfill content group key")?;
            updated += 1;
        }
        Ok(updated)
    }

    /// Return member ids for a real content group. `status` may be `all`,
    /// `banned`, or `unbanned`; sentinels such as `session:<id>` are never
    /// treated as groups.
    pub async fn content_group_session_ids(
        &self,
        content_group_key: &str,
        status: &str,
        exclude_session_id: Option<i64>,
    ) -> anyhow::Result<Vec<i64>> {
        let key = content_group_key.trim();
        if key.is_empty() || key.starts_with("session:") {
            return Ok(Vec::new());
        }
        let rows = query_scalar::<_, i64>(
            "SELECT id
             FROM llm_moderation_banned_sessions
             WHERE content_group_key = $1
               AND content_group_key <> ''
               AND keyword_set_hash NOT LIKE 'upstream-policy:%'
               AND ($2 = 'all' OR status = $2)
               AND ($3::bigint IS NULL OR id <> $3)
             ORDER BY banned_at_ms DESC, id DESC",
        )
        .bind(key)
        .bind(status.trim())
        .bind(exclude_session_id)
        .fetch_all(&self.pool)
        .await
        .context("list content group session ids")?;
        Ok(rows)
    }

    /// Insert a queued item.
    pub(crate) async fn create_item(&self, input: NewReviewItem<'_>) -> anyhow::Result<ReviewItem> {
        let item_id = uuid::Uuid::new_v4().to_string();
        let packet_json = postgres_json_text(input.review_packet)?;
        let now = now_ms();
        query(
            "INSERT INTO llm_moderation_ai_review_items (
                id, run_id, banned_session_id, hit_key, session_key, session_id,
                matched_keyword, review_fingerprint, item_status, review_packet_json, prompt,
                created_at_ms, updated_at_ms
             )
             VALUES (
                $1::uuid, $2::uuid, $3, $4, $5, $6, $7, $8, 'queued', $9::jsonb, $10, $11, $11
             )",
        )
        .bind(&item_id)
        .bind(input.run_id)
        .bind(input.banned_session_id)
        .bind(input.hit_key)
        .bind(input.session_key)
        .bind(input.session_id)
        .bind(input.matched_keyword)
        .bind(input.review_fingerprint)
        .bind(packet_json)
        .bind(input.prompt)
        .bind(now)
        .execute(&self.pool)
        .await
        .context("create ai review item")?;
        self.get_item(&item_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("created review item was not found"))
    }

    /// Load one review item.
    pub async fn get_item(&self, id: &str) -> anyhow::Result<Option<ReviewItem>> {
        let row = query(safe_sql(format!(
            "SELECT {} FROM llm_moderation_ai_review_items WHERE id = $1::uuid",
            ITEM_COLUMNS
        )))
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .context("load ai review item")?;
        row.as_ref().map(item_from_row).transpose()
    }

    /// Load one review item summary without the heavy payload columns.
    pub async fn get_item_summary(&self, id: &str) -> anyhow::Result<Option<ReviewItemSummary>> {
        let row = query(safe_sql(format!(
            "SELECT {} FROM llm_moderation_ai_review_items WHERE id = $1::uuid",
            ITEM_SUMMARY_COLUMNS
        )))
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .context("load ai review item summary")?;
        row.as_ref().map(item_summary_from_row).transpose()
    }

    /// List items for one run.
    pub async fn list_items(&self, run_id: &str) -> anyhow::Result<Vec<ReviewItem>> {
        let rows = query(safe_sql(format!(
            "SELECT {} FROM llm_moderation_ai_review_items
             WHERE run_id = $1::uuid
             ORDER BY created_at_ms ASC, id ASC",
            ITEM_COLUMNS
        )))
        .bind(run_id)
        .fetch_all(&self.pool)
        .await
        .context("list ai review items")?;
        rows.iter().map(item_from_row).collect()
    }

    /// List lightweight item summaries for one run.
    pub async fn list_item_summaries(
        &self,
        run_id: &str,
    ) -> anyhow::Result<Vec<ReviewItemSummary>> {
        let rows = query(safe_sql(format!(
            "SELECT {} FROM llm_moderation_ai_review_items
             WHERE run_id = $1::uuid
             ORDER BY created_at_ms ASC, id ASC",
            ITEM_SUMMARY_COLUMNS
        )))
        .bind(run_id)
        .fetch_all(&self.pool)
        .await
        .context("list ai review item summaries")?;
        rows.iter().map(item_summary_from_row).collect()
    }

    /// Record a model failure for an item.
    pub async fn mark_item_model_failed(
        &self,
        id: &str,
        raw: &str,
        error: &str,
        parsed_response: &Value,
    ) -> anyhow::Result<()> {
        let parsed_json = serde_json::to_string(parsed_response)?;
        query(
            "UPDATE llm_moderation_ai_review_items
             SET item_status = 'model_failed', raw_response = $2, error = $3,
                 parsed_response_json = $4::jsonb, updated_at_ms = $5
             WHERE id = $1::uuid",
        )
        .bind(id)
        .bind(raw)
        .bind(error)
        .bind(parsed_json)
        .bind(now_ms())
        .execute(&self.pool)
        .await
        .context("mark ai review item model failed")?;
        Ok(())
    }

    /// Replace the audit packet/prompt for an item after a context-size retry
    /// switches from the full packet to a compact packet.
    pub(crate) async fn replace_item_packet_and_prompt(
        &self,
        id: &str,
        review_packet: &Value,
        prompt: &str,
    ) -> anyhow::Result<()> {
        let packet_json = serde_json::to_string(review_packet)?;
        query(
            "UPDATE llm_moderation_ai_review_items
             SET review_packet_json = $2::jsonb, prompt = $3, updated_at_ms = $4
             WHERE id = $1::uuid",
        )
        .bind(id)
        .bind(packet_json)
        .bind(prompt)
        .bind(now_ms())
        .execute(&self.pool)
        .await
        .context("replace ai review item packet and prompt")?;
        Ok(())
    }

    /// Record a parsed model decision for an item.
    pub async fn record_item_decision(
        &self,
        id: &str,
        raw: &str,
        decision: &ReviewDecision,
    ) -> anyhow::Result<()> {
        let parsed_json = serde_json::to_string(decision)?;
        let suggested_json = serde_json::to_string(&decision.keyword_candidates)?;
        query(
            "UPDATE llm_moderation_ai_review_items
             SET item_status = 'parsed', decision = $2, confidence = $3, raw_response = $4,
                 parsed_response_json = $5::jsonb, suggested_keywords_json = $6::jsonb,
                 updated_at_ms = $7
             WHERE id = $1::uuid",
        )
        .bind(id)
        .bind(decision.decision.as_str())
        .bind(decision.confidence)
        .bind(raw)
        .bind(parsed_json)
        .bind(suggested_json)
        .bind(now_ms())
        .execute(&self.pool)
        .await
        .context("record ai review item decision")?;
        Ok(())
    }

    /// Record action outcome for an item.
    pub async fn record_item_action(
        &self,
        id: &str,
        success: bool,
        summary: &str,
        inserted_keywords: &[String],
        error: Option<&str>,
    ) -> anyhow::Result<()> {
        let inserted_json = serde_json::to_string(inserted_keywords)?;
        let status = if success { "action_applied" } else { "action_failed" };
        query(
            "UPDATE llm_moderation_ai_review_items
             SET item_status = $2, action_status = $2, action_summary = $3,
                 inserted_keywords_json = $4::jsonb, error = $5, updated_at_ms = $6
             WHERE id = $1::uuid",
        )
        .bind(id)
        .bind(status)
        .bind(summary)
        .bind(inserted_json)
        .bind(error)
        .bind(now_ms())
        .execute(&self.pool)
        .await
        .context("record ai review item action")?;
        Ok(())
    }

    /// Record that an operator rolled back an applied AI action.
    pub async fn record_item_rollback(
        &self,
        id: &str,
        rollback_status: &str,
        note: &str,
    ) -> anyhow::Result<()> {
        let now = now_ms();
        query(
            "UPDATE llm_moderation_ai_review_items
             SET rollback_status = $2,
                 rollback_note = $3,
                 rolled_back_at_ms = $4,
                 updated_at_ms = $4
             WHERE id = $1::uuid",
        )
        .bind(id)
        .bind(rollback_status)
        .bind(note)
        .bind(now)
        .execute(&self.pool)
        .await
        .context("record ai review item rollback")?;
        Ok(())
    }

    /// Record manually imported keyword candidates for an item.
    pub async fn record_keyword_import(
        &self,
        id: &str,
        inserted_keywords: &[String],
        summary: &str,
        error: Option<&str>,
    ) -> anyhow::Result<()> {
        let inserted_json = serde_json::to_string(inserted_keywords)?;
        query(
            "UPDATE llm_moderation_ai_review_items
             SET inserted_keywords_json = $2::jsonb,
                 action_summary = $3,
                 error = $4,
                 updated_at_ms = $5
             WHERE id = $1::uuid",
        )
        .bind(id)
        .bind(inserted_json)
        .bind(summary)
        .bind(error)
        .bind(now_ms())
        .execute(&self.pool)
        .await
        .context("record ai review keyword import")?;
        Ok(())
    }

    /// Append a run event.
    pub async fn add_event(
        &self,
        run_id: &str,
        item_id: Option<&str>,
        event_type: &str,
        level: &str,
        message: &str,
        payload: &Value,
    ) -> anyhow::Result<()> {
        let payload_json = serde_json::to_string(payload)?;
        query(
            "INSERT INTO llm_moderation_ai_review_events (
                run_id, item_id, event_type, level, message, payload_json, created_at_ms
             )
             VALUES ($1::uuid, $2::uuid, $3, $4, $5, $6::jsonb, $7)",
        )
        .bind(run_id)
        .bind(item_id)
        .bind(event_type)
        .bind(level)
        .bind(message)
        .bind(payload_json)
        .bind(now_ms())
        .execute(&self.pool)
        .await
        .context("insert ai review event")?;
        Ok(())
    }

    /// List banned sessions with each one's latest AI-review verdict.
    ///
    /// `status` is `banned` / `unbanned` / `all`; `order_asc` sorts
    /// oldest-first (used by the "all" view). The moderation and AI-review
    /// tables share this control DB, so a single lateral join attaches the
    /// review status.
    #[allow(
        clippy::too_many_arguments,
        reason = "one flat filter set for the session browser query"
    )]
    pub async fn list_banned_sessions_with_review(
        &self,
        status: &str,
        search: &str,
        reviewed: &str,
        group: &str,
        order_asc: bool,
        limit: i64,
        offset: i64,
    ) -> anyhow::Result<(Vec<ReviewedSessionRow>, i64)> {
        let dir = if order_asc { "ASC" } else { "DESC" };
        let pattern = format!("%{}%", search.trim());
        let ai_reviewed_predicate = ai_reviewed_item_predicate("i");
        // Review-state facets. `r.*` is null when no AI-review item exists; a
        // human review sets s.reviewed_at_ms with a non-`ai-review` note (AI
        // notes always start with `ai-review`).
        let review_clause = match reviewed {
            "ai" => "AND r.updated_at_ms IS NOT NULL",
            "human" => {
                "AND s.reviewed_at_ms IS NOT NULL AND (s.review_note IS NULL OR s.review_note NOT \
                 ILIKE 'ai-review%')"
            },
            "reviewed" => "AND (r.updated_at_ms IS NOT NULL OR s.reviewed_at_ms IS NOT NULL)",
            "none" | "unreviewed" => "AND r.updated_at_ms IS NULL AND s.reviewed_at_ms IS NULL",
            _ => "",
        };
        // `$4` is an optional exact content-group filter (used to drill into one
        // group's members); empty means "no group filter".
        let from_where = format!(
            "FROM llm_moderation_banned_sessions s
             LEFT JOIN LATERAL (
                 SELECT decision, item_status, rolled_back_at_ms, updated_at_ms
                 FROM llm_moderation_ai_review_items i
                 WHERE i.banned_session_id = s.id
                   AND {ai_reviewed_predicate}
                 ORDER BY i.updated_at_ms DESC, i.id DESC
                 LIMIT 1
             ) r ON TRUE
             WHERE ($1 = 'all' OR s.status = $1)
               AND ($2 = '' OR s.hit_key ILIKE $3 OR s.session_id ILIKE $3
                    OR s.matched_keyword ILIKE $3 OR s.session_key ILIKE $3
                    OR s.key_name ILIKE $3)
               AND ($4 = '' OR
                    COALESCE(NULLIF(s.content_group_key, ''), 'session:' || s.id::text) = $4)
               {review_clause}"
        );

        let total: i64 = query_scalar(safe_sql(format!("SELECT count(*) {from_where}")))
            .bind(status)
            .bind(search.trim())
            .bind(&pattern)
            .bind(group)
            .fetch_one(&self.pool)
            .await
            .context("count banned sessions with review")?;

        let rows = query(safe_sql(format!(
            "SELECT s.id, s.hit_key, s.session_key, s.provider, s.key_name, s.session_id,
                    s.matched_keyword, s.matched_categories::text AS matched_categories_text,
                    s.content_group_key, s.status, s.banned_at_ms, s.reviewed_at_ms, s.review_note,
                    (s.reviewed_at_ms IS NOT NULL
                        AND (s.review_note IS NULL OR s.review_note NOT ILIKE 'ai-review%'))
                        AS human_reviewed,
                    r.decision AS review_decision, r.item_status AS review_status,
                    (r.rolled_back_at_ms IS NOT NULL) AS review_rolled_back,
                    r.updated_at_ms AS review_at_ms
             {from_where}
             ORDER BY s.banned_at_ms {dir}, s.id {dir}
             LIMIT $5 OFFSET $6"
        )))
        .bind(status)
        .bind(search.trim())
        .bind(&pattern)
        .bind(group)
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.pool)
        .await
        .context("list banned sessions with review")?;
        let sessions = rows
            .iter()
            .map(reviewed_session_from_row)
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok((sessions, total))
    }

    /// List content groups (banned sessions clustered by identical normalized
    /// dialogue) for the console's group-first browser. Ungrouped rows (empty
    /// content key) each form their own singleton group keyed `session:<id>`.
    ///
    /// Facets mirror [`Self::list_banned_sessions_with_review`]: `status`
    /// filters member status, `search` matches representative fields, and
    /// `reviewed` filters by whether the group has any AI / human review.
    pub async fn list_session_groups(
        &self,
        status: &str,
        search: &str,
        reviewed: &str,
        order_asc: bool,
        limit: i64,
        offset: i64,
    ) -> anyhow::Result<(Vec<SessionGroupRow>, i64)> {
        let dir = if order_asc { "ASC" } else { "DESC" };
        let pattern = format!("%{}%", search.trim());
        let ai_reviewed_predicate = ai_reviewed_item_predicate("i");
        // Per-member review flags computed via the same lateral join, then
        // aggregated per group so the facet can filter on group-level review.
        let review_having = match reviewed {
            "ai" => "HAVING bool_or(m.ai_reviewed)",
            "human" => "HAVING bool_or(m.human_reviewed)",
            "reviewed" => "HAVING bool_or(m.ai_reviewed OR m.human_reviewed)",
            "none" | "unreviewed" => "HAVING NOT bool_or(m.ai_reviewed OR m.human_reviewed)",
            _ => "",
        };
        // Effective group key: real content key, or a per-session singleton for
        // ungrouped rows so unrelated empty-key sessions never collapse.
        let from_where = format!(
            "FROM (
                 SELECT
                     COALESCE(NULLIF(s.content_group_key, ''), 'session:' || s.id::text)
                         AS group_key,
                     s.content_group_key,
                     s.id, s.matched_keyword, s.matched_categories::text AS cats,
                     s.status, s.banned_at_ms, s.hit_key, s.session_id, s.session_key,
                     s.key_name, s.provider,
                     (r.updated_at_ms IS NOT NULL) AS ai_reviewed,
                     r.updated_at_ms AS updated_sort,
                     (s.reviewed_at_ms IS NOT NULL
                         AND (s.review_note IS NULL
                              OR s.review_note NOT ILIKE 'ai-review%')) AS human_reviewed,
                     r.decision AS ai_decision
                 FROM llm_moderation_banned_sessions s
                 LEFT JOIN LATERAL (
                     SELECT decision, updated_at_ms
                     FROM llm_moderation_ai_review_items i
                     WHERE i.banned_session_id = s.id
                       AND {ai_reviewed_predicate}
                     ORDER BY i.updated_at_ms DESC, i.id DESC
                     LIMIT 1
                 ) r ON TRUE
                 WHERE ($1 = 'all' OR s.status = $1)
                   AND ($2 = '' OR s.hit_key ILIKE $3 OR s.session_id ILIKE $3
                        OR s.matched_keyword ILIKE $3 OR s.session_key ILIKE $3
                        OR s.key_name ILIKE $3)
             ) m
             GROUP BY m.group_key
             {review_having}"
        );

        let total: i64 =
            query_scalar(safe_sql(format!("SELECT count(*) FROM (SELECT 1 {from_where}) g")))
                .bind(status)
                .bind(search.trim())
                .bind(&pattern)
                .fetch_one(&self.pool)
                .await
                .context("count session groups")?;

        // Representative fields come from the most-recently-banned member via a
        // correlated pick on max(banned_at_ms).
        let rows = query(safe_sql(format!(
            "SELECT
                 max(m.content_group_key) FILTER (WHERE m.content_group_key <> '') AS \
             content_group_key,
                 m.group_key,
                 count(*) AS member_count,
                 count(*) FILTER (WHERE m.status = 'banned') AS banned_count,
                 max(m.banned_at_ms) AS latest_banned_at_ms,
                 min(m.banned_at_ms) AS earliest_banned_at_ms,
                 (array_agg(m.matched_keyword ORDER BY m.banned_at_ms DESC, m.id DESC))[1] AS \
             matched_keyword,
                 (array_agg(m.cats ORDER BY m.banned_at_ms DESC, m.id DESC))[1] AS \
             matched_categories_text,
                 (array_agg(m.session_id ORDER BY m.banned_at_ms DESC, m.id DESC))[1] AS \
             session_id,
                 (array_agg(m.provider ORDER BY m.banned_at_ms DESC, m.id DESC))[1] AS provider,
                 (array_agg(m.id ORDER BY m.banned_at_ms DESC, m.id DESC))[1] AS representative_id,
                 bool_or(m.ai_reviewed) AS ai_reviewed,
                 bool_or(m.human_reviewed) AS human_reviewed,
                 (array_agg(m.ai_decision ORDER BY m.updated_sort DESC NULLS LAST, m.id DESC))[1] \
             AS ai_decision
             {from_where}
             ORDER BY latest_banned_at_ms {dir}, m.group_key {dir}
             LIMIT $4 OFFSET $5"
        )))
        .bind(status)
        .bind(search.trim())
        .bind(&pattern)
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.pool)
        .await
        .context("list session groups")?;
        let groups = rows
            .iter()
            .map(session_group_from_row)
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok((groups, total))
    }

    /// Load the latest AI-review item for a banned session (for the session
    /// detail view), or `None` if the session was never AI-reviewed.
    pub async fn latest_review_item_by_session(
        &self,
        banned_session_id: i64,
    ) -> anyhow::Result<Option<ReviewItem>> {
        let row = query(safe_sql(format!(
            "SELECT {ITEM_COLUMNS} FROM llm_moderation_ai_review_items
             WHERE banned_session_id = $1
             ORDER BY updated_at_ms DESC, id DESC
             LIMIT 1"
        )))
        .bind(banned_session_id)
        .fetch_optional(&self.pool)
        .await
        .context("load latest review item by session")?;
        row.as_ref().map(item_from_row).transpose()
    }

    /// Load the latest AI-review item summary for a banned session.
    pub async fn latest_review_item_summary_by_session(
        &self,
        banned_session_id: i64,
    ) -> anyhow::Result<Option<ReviewItemSummary>> {
        let row = query(safe_sql(format!(
            "SELECT {ITEM_SUMMARY_COLUMNS} FROM llm_moderation_ai_review_items
             WHERE banned_session_id = $1
             ORDER BY updated_at_ms DESC, id DESC
             LIMIT 1"
        )))
        .bind(banned_session_id)
        .fetch_optional(&self.pool)
        .await
        .context("load latest review item summary by session")?;
        row.as_ref().map(item_summary_from_row).transpose()
    }

    /// List events for one run.
    pub async fn list_events(
        &self,
        run_id: &str,
        after_id: i64,
    ) -> anyhow::Result<Vec<ReviewEvent>> {
        let rows = query(
            "SELECT id, run_id::text, item_id::text, event_type, level, message,
                    payload_json::text, created_at_ms
             FROM llm_moderation_ai_review_events
             WHERE run_id = $1::uuid AND id > $2
             ORDER BY id ASC",
        )
        .bind(run_id)
        .bind(after_id)
        .fetch_all(&self.pool)
        .await
        .context("list ai review events")?;
        rows.iter().map(event_from_row).collect()
    }
}

/// Run counters updated as the worker progresses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunCounter {
    /// Reviewed sessions.
    Reviewed(i64),
    /// Unbanned sessions.
    Unbanned(i64),
    /// Kept-banned sessions.
    KeptBanned(i64),
    /// Inserted keywords.
    KeywordsInserted(i64),
    /// Failed items.
    Failed(i64),
}

impl RunCounter {
    fn column(self) -> &'static str {
        match self {
            Self::Reviewed(_) => "reviewed_sessions",
            Self::Unbanned(_) => "unbanned_sessions",
            Self::KeptBanned(_) => "kept_banned_sessions",
            Self::KeywordsInserted(_) => "keywords_inserted",
            Self::Failed(_) => "failure_count",
        }
    }

    fn amount(self) -> i64 {
        match self {
            Self::Reviewed(value)
            | Self::Unbanned(value)
            | Self::KeptBanned(value)
            | Self::KeywordsInserted(value)
            | Self::Failed(value) => value.max(0),
        }
    }
}

fn can_delete_model_profile(
    profile: &ModelProfile,
    active_profile_id: Option<i64>,
) -> Result<(), DeleteModelProfileRejection> {
    if profile.is_default {
        return Err(DeleteModelProfileRejection::DefaultProfile);
    }
    if active_profile_id == Some(profile.id) {
        return Err(DeleteModelProfileRejection::ActiveProfile);
    }
    Ok(())
}

const RUN_COLUMNS: &str = "id::text, status, model_profile_id, model_profile_snapshot_json::text,
    filter_status, filter_search, limit_rows, dry_run, rerun_reviewed, total_sessions,
    reviewed_sessions, unbanned_sessions, kept_banned_sessions,
    keywords_inserted, failure_count, error, started_at_ms, completed_at_ms, created_at_ms,
    updated_at_ms";

const ITEM_COLUMNS: &str = "id::text, run_id::text, banned_session_id, hit_key, session_key,
    session_id, matched_keyword, review_fingerprint, item_status, decision, confidence,
    review_packet_json::text, prompt, raw_response, parsed_response_json::text,
    suggested_keywords_json::text, inserted_keywords_json::text, action_status, action_summary,
    error, rollback_status, rollback_note, rolled_back_at_ms, created_at_ms, updated_at_ms";

const ITEM_SUMMARY_COLUMNS: &str = "id::text AS id, run_id::text AS run_id, banned_session_id,
    hit_key, session_key, session_id, matched_keyword, review_fingerprint, item_status,
    decision, confidence, COALESCE(review_packet_json -> 'matched_categories', '[]'::jsonb)::text
        AS matched_categories_json, COALESCE(review_packet_json ->> 'matched_context', '')
        AS matched_context, COALESCE(review_packet_json ->> 'packet_mode', '') AS packet_mode,
    NULLIF(review_packet_json ->> 'truncation_reason', '') AS truncation_reason,
    CASE
        WHEN jsonb_typeof(review_packet_json -> 'original_review_text_chars') = 'number'
            THEN (review_packet_json ->> 'original_review_text_chars')::bigint
        ELSE NULL
    END AS original_review_text_chars,
    CASE
        WHEN jsonb_typeof(review_packet_json -> 'kept_review_text_chars') = 'number'
            THEN (review_packet_json ->> 'kept_review_text_chars')::bigint
        ELSE NULL
    END AS kept_review_text_chars,
    COALESCE(review_packet_json -> 'omitted_preview_items', '[]'::jsonb)::text
        AS omitted_preview_items_json,
    COALESCE(parsed_response_json, '{}'::jsonb)::text AS parsed_response_json,
    COALESCE(suggested_keywords_json, '[]'::jsonb)::text AS suggested_keywords_json,
    COALESCE(inserted_keywords_json, '[]'::jsonb)::text AS inserted_keywords_json,
    action_status, action_summary, error, rollback_status, rollback_note, rolled_back_at_ms,
    created_at_ms, updated_at_ms";

fn profile_from_row(row: &PgRow) -> anyhow::Result<ModelProfile> {
    Ok(ModelProfile {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        provider: ModelProvider::parse(row.try_get::<String, _>("provider")?.as_str())?,
        base_url: row.try_get("base_url")?,
        model: row.try_get("model")?,
        api_key_env: row.try_get("api_key_env")?,
        api_key: row.try_get("api_key")?,
        has_api_key: row.try_get("has_api_key")?,
        temperature: row.try_get("temperature")?,
        max_tokens: row.try_get("max_tokens")?,
        timeout_ms: row.try_get("timeout_ms")?,
        is_default: row.try_get("is_default")?,
        disabled: row.try_get("disabled")?,
        last_test_status: row.try_get("last_test_status")?,
        last_test_latency_ms: row.try_get("last_test_latency_ms")?,
        last_test_error: row.try_get("last_test_error")?,
        last_tested_at_ms: row.try_get("last_tested_at_ms")?,
        created_at_ms: row.try_get("created_at_ms")?,
        updated_at_ms: row.try_get("updated_at_ms")?,
    })
}

fn normalize_api_key(api_key: Option<String>) -> Option<String> {
    api_key
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn run_from_row(row: &PgRow) -> anyhow::Result<ReviewRun> {
    Ok(ReviewRun {
        id: row.try_get(0)?,
        status: row.try_get(1)?,
        model_profile_id: row.try_get(2)?,
        model_profile_snapshot: parse_json_text(row.try_get::<String, _>(3)?)?,
        filter_status: row.try_get(4)?,
        filter_search: row.try_get(5)?,
        limit_rows: row.try_get(6)?,
        dry_run: row.try_get(7)?,
        rerun_reviewed: row.try_get(8)?,
        total_sessions: row.try_get(9)?,
        reviewed_sessions: row.try_get(10)?,
        unbanned_sessions: row.try_get(11)?,
        kept_banned_sessions: row.try_get(12)?,
        keywords_inserted: row.try_get(13)?,
        failure_count: row.try_get(14)?,
        error: row.try_get(15)?,
        started_at_ms: row.try_get(16)?,
        completed_at_ms: row.try_get(17)?,
        created_at_ms: row.try_get(18)?,
        updated_at_ms: row.try_get(19)?,
    })
}

fn item_from_row(row: &PgRow) -> anyhow::Result<ReviewItem> {
    Ok(ReviewItem {
        id: row.try_get(0)?,
        run_id: row.try_get(1)?,
        banned_session_id: row.try_get(2)?,
        hit_key: row.try_get(3)?,
        session_key: row.try_get(4)?,
        session_id: row.try_get(5)?,
        matched_keyword: row.try_get(6)?,
        review_fingerprint: row.try_get(7)?,
        item_status: row.try_get(8)?,
        decision: row.try_get(9)?,
        confidence: row.try_get(10)?,
        review_packet: parse_json_text(row.try_get::<String, _>(11)?)?,
        prompt: row.try_get(12)?,
        raw_response: row.try_get(13)?,
        parsed_response: parse_json_text(row.try_get::<String, _>(14)?)?,
        suggested_keywords: parse_json_text(row.try_get::<String, _>(15)?)?,
        inserted_keywords: parse_json_text(row.try_get::<String, _>(16)?)?,
        action_status: row.try_get(17)?,
        action_summary: row.try_get(18)?,
        error: row.try_get(19)?,
        rollback_status: row.try_get(20)?,
        rollback_note: row.try_get(21)?,
        rolled_back_at_ms: row.try_get(22)?,
        created_at_ms: row.try_get(23)?,
        updated_at_ms: row.try_get(24)?,
    })
}

fn item_summary_from_row(row: &PgRow) -> anyhow::Result<ReviewItemSummary> {
    let matched_categories_text: String = row.try_get("matched_categories_json")?;
    let omitted_preview_items_text: String = row.try_get("omitted_preview_items_json")?;
    Ok(ReviewItemSummary {
        id: row.try_get("id")?,
        run_id: row.try_get("run_id")?,
        banned_session_id: row.try_get("banned_session_id")?,
        hit_key: row.try_get("hit_key")?,
        session_key: row.try_get("session_key")?,
        session_id: row.try_get("session_id")?,
        matched_keyword: row.try_get("matched_keyword")?,
        review_fingerprint: row.try_get("review_fingerprint")?,
        item_status: row.try_get("item_status")?,
        decision: row.try_get("decision")?,
        confidence: row.try_get("confidence")?,
        matched_categories: serde_json::from_str(&matched_categories_text).unwrap_or_default(),
        matched_context: row.try_get("matched_context")?,
        packet_mode: row.try_get("packet_mode")?,
        truncation_reason: row.try_get("truncation_reason")?,
        original_review_text_chars: row.try_get("original_review_text_chars")?,
        kept_review_text_chars: row.try_get("kept_review_text_chars")?,
        omitted_preview_items: serde_json::from_str(&omitted_preview_items_text)
            .unwrap_or_default(),
        parsed_response: parse_json_text(row.try_get("parsed_response_json")?)?,
        suggested_keywords: parse_json_text(row.try_get("suggested_keywords_json")?)?,
        inserted_keywords: parse_json_text(row.try_get("inserted_keywords_json")?)?,
        action_status: row.try_get("action_status")?,
        action_summary: row.try_get("action_summary")?,
        error: row.try_get("error")?,
        rollback_status: row.try_get("rollback_status")?,
        rollback_note: row.try_get("rollback_note")?,
        rolled_back_at_ms: row.try_get("rolled_back_at_ms")?,
        created_at_ms: row.try_get("created_at_ms")?,
        updated_at_ms: row.try_get("updated_at_ms")?,
    })
}

fn reviewed_session_from_row(row: &PgRow) -> anyhow::Result<ReviewedSessionRow> {
    let categories_text: String = row.try_get("matched_categories_text")?;
    Ok(ReviewedSessionRow {
        id: row.try_get("id")?,
        hit_key: row.try_get("hit_key")?,
        session_key: row.try_get("session_key")?,
        provider: row.try_get("provider")?,
        key_name: row.try_get("key_name")?,
        session_id: row.try_get("session_id")?,
        matched_keyword: row.try_get("matched_keyword")?,
        matched_categories: serde_json::from_str(&categories_text).unwrap_or_default(),
        content_group_key: row.try_get("content_group_key")?,
        status: row.try_get("status")?,
        banned_at_ms: row.try_get("banned_at_ms")?,
        reviewed_at_ms: row.try_get("reviewed_at_ms")?,
        review_note: row.try_get("review_note")?,
        human_reviewed: row.try_get("human_reviewed")?,
        review_decision: row.try_get("review_decision")?,
        review_status: row.try_get("review_status")?,
        review_rolled_back: row.try_get("review_rolled_back")?,
        review_at_ms: row.try_get("review_at_ms")?,
    })
}

fn session_group_from_row(row: &PgRow) -> anyhow::Result<SessionGroupRow> {
    let categories_text: String = row.try_get("matched_categories_text")?;
    Ok(SessionGroupRow {
        group_key: row.try_get("group_key")?,
        content_group_key: row
            .try_get::<Option<String>, _>("content_group_key")?
            .unwrap_or_default(),
        representative_id: row.try_get("representative_id")?,
        member_count: row.try_get("member_count")?,
        banned_count: row.try_get("banned_count")?,
        latest_banned_at_ms: row.try_get("latest_banned_at_ms")?,
        earliest_banned_at_ms: row.try_get("earliest_banned_at_ms")?,
        matched_keyword: row
            .try_get::<Option<String>, _>("matched_keyword")?
            .unwrap_or_default(),
        matched_categories: serde_json::from_str(&categories_text).unwrap_or_default(),
        session_id: row
            .try_get::<Option<String>, _>("session_id")?
            .unwrap_or_default(),
        provider: row
            .try_get::<Option<String>, _>("provider")?
            .unwrap_or_default(),
        ai_reviewed: row.try_get("ai_reviewed")?,
        human_reviewed: row.try_get("human_reviewed")?,
        ai_decision: row.try_get("ai_decision")?,
    })
}

fn prompt_from_row(row: &PgRow) -> anyhow::Result<ReviewPrompt> {
    Ok(ReviewPrompt {
        id: row.try_get("id")?,
        slot: row.try_get("slot")?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        content: row.try_get("content")?,
        updated_by: row.try_get("updated_by")?,
        created_at_ms: row.try_get("created_at_ms")?,
        updated_at_ms: row.try_get("updated_at_ms")?,
    })
}

fn loop_state_from_row(row: &PgRow) -> anyhow::Result<ReviewLoopState> {
    Ok(ReviewLoopState {
        id: row.try_get(0)?,
        enabled: row.try_get(1)?,
        interval_seconds: row.try_get(2)?,
        batch_limit: row.try_get(3)?,
        active_profile_id: row.try_get(4)?,
        current_run_id: row.try_get(5)?,
        last_run_id: row.try_get(6)?,
        last_tick_at_ms: row.try_get(7)?,
        next_tick_at_ms: row.try_get(8)?,
        last_error: row.try_get(9)?,
        created_at_ms: row.try_get(10)?,
        updated_at_ms: row.try_get(11)?,
    })
}

fn event_from_row(row: &PgRow) -> anyhow::Result<ReviewEvent> {
    Ok(ReviewEvent {
        id: row.try_get(0)?,
        run_id: row.try_get(1)?,
        item_id: row.try_get(2)?,
        event_type: row.try_get(3)?,
        level: row.try_get(4)?,
        message: row.try_get(5)?,
        payload: parse_json_text(row.try_get::<String, _>(6)?)?,
        created_at_ms: row.try_get(7)?,
    })
}

fn parse_json_text(raw: String) -> anyhow::Result<Value> {
    serde_json::from_str(&raw).with_context(|| format!("parse postgres JSON value `{raw}`"))
}

// PostgreSQL jsonb cannot represent U+0000, so retain it as an explicit escape
// marker.
fn postgres_json_text(value: &Value) -> anyhow::Result<String> {
    fn replace_nul(value: &mut Value) {
        match value {
            Value::String(text) => {
                if text.contains('\0') {
                    *text = text.replace('\0', "\\u0000");
                }
            },
            Value::Array(values) => values.iter_mut().for_each(replace_nul),
            Value::Object(values) => values.values_mut().for_each(replace_nul),
            Value::Null | Value::Bool(_) | Value::Number(_) => {},
        }
    }

    let mut value = value.clone();
    replace_nul(&mut value);
    serde_json::to_string(&value).context("serialize postgres JSON value")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ai_reviewed_predicate_requires_action_or_model_reply() {
        let predicate = ai_reviewed_item_predicate("i");

        assert!(predicate.contains("i.item_status = 'action_applied'"));
        assert!(predicate.contains("NULLIF(btrim(i.raw_response), '') IS NOT NULL"));
        assert!(!predicate.contains("i.updated_at_ms IS NOT NULL"));
    }

    #[test]
    fn delete_model_profile_guard_rejects_default_or_active_profiles() {
        let mut profile = sample_model_profile();

        profile.is_default = true;
        assert!(can_delete_model_profile(&profile, Some(2)).is_err());

        profile.is_default = false;
        assert!(can_delete_model_profile(&profile, Some(profile.id)).is_err());

        assert!(can_delete_model_profile(&profile, Some(2)).is_ok());
        assert!(can_delete_model_profile(&profile, None).is_ok());
    }

    #[test]
    fn model_profile_snapshot_is_immutable_copy() {
        let mut profile = sample_model_profile();
        profile.is_default = true;

        let snapshot = ModelProfileSnapshot::from(&profile);
        profile.model = "changed".to_string();

        assert_eq!(snapshot.model, "gemini-3-flash");
        assert_eq!(snapshot.base_url, "http://127.0.0.1:8045/v1");
    }

    #[test]
    fn model_profile_json_never_exposes_manual_api_key() {
        let mut profile = sample_model_profile();
        profile.api_key = Some("super-secret".to_string());
        profile.has_api_key = true;

        let encoded = serde_json::to_value(&profile).expect("model profile should serialize");

        assert_eq!(encoded["has_api_key"], true);
        assert!(encoded.get("api_key").is_none());
        assert!(!format!("{profile:?}").contains("super-secret"));
    }

    #[test]
    fn postgres_json_text_escapes_nul_without_changing_literal_escape_text() {
        let value = serde_json::json!({
            "nested": ["before\0after", { "literal": "before\\u0000after" }],
        });

        let encoded = postgres_json_text(&value).expect("postgres JSON should serialize");
        let decoded: Value = serde_json::from_str(&encoded).expect("encoded JSON should parse");

        assert_eq!(decoded["nested"][0], "before\\u0000after");
        assert_eq!(decoded["nested"][1]["literal"], "before\\u0000after");
    }

    fn sample_model_profile() -> ModelProfile {
        ModelProfile {
            id: 1,
            name: "local".to_string(),
            provider: ModelProvider::OpenaiCompatible,
            base_url: "http://127.0.0.1:8045/v1".to_string(),
            model: "gemini-3-flash".to_string(),
            api_key_env: "AI_KEY".to_string(),
            api_key: None,
            has_api_key: false,
            temperature: Some(0.0),
            max_tokens: Some(1024),
            timeout_ms: 120000,
            is_default: true,
            disabled: false,
            last_test_status: None,
            last_test_latency_ms: None,
            last_test_error: None,
            last_tested_at_ms: None,
            created_at_ms: 1,
            updated_at_ms: 1,
        }
    }
}
