//! Local HTTP API for the TypeScript AI review console.

use std::{
    collections::{BTreeMap, HashSet},
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::Context;
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{delete, get, patch, post},
    Json, Router,
};
use llm_access_core::store::{AdminModerationStore, MODERATION_SESSION_STATUS_BANNED};
use llm_access_store::postgres::PostgresControlRepository;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::task::JoinHandle;

use crate::{
    actions::AdminClient,
    config::{
        AppConfig, LoopSettingsPatch, ModelProbeRequest, ModelProfile, ModelProfilePatch,
        NewModelProfile, ReviewLoopState, RunRequest,
    },
    db::{AiReviewStore, ReviewEvent, ReviewItem, ReviewItemSummary, ReviewRun},
    model::{AiReviewModel, RigModelAdapter, MODEL_PROFILE_COMPLETION_PROBE_PROMPT},
    packet::build_review_packet,
    worker::{ReviewWorker, RunStartValidationError},
};

const LOOP_STATE_RETRY_INITIAL_DELAY: Duration = Duration::from_secs(1);
const LOOP_STATE_RETRY_MAX_DELAY: Duration = Duration::from_secs(30);
const LOOP_STATE_LOAD_TIMEOUT: Duration = Duration::from_secs(10);

/// Start the local AI review console API.
pub async fn serve(config: AppConfig, bind: SocketAddr) -> anyhow::Result<()> {
    let store = AiReviewStore::connect(&config.database_url).await?;
    // Backfill content group keys for pre-existing rows in the background so the
    // group browser and per-group review work without first waiting for a
    // review run to key them.
    {
        let store = store.clone();
        tokio::spawn(async move {
            loop {
                match store.backfill_content_group_keys(2_000).await {
                    Ok(0) => break,
                    Ok(count) => {
                        tracing::info!("content group backfill keyed {count} banned session(s)");
                    },
                    Err(err) => {
                        tracing::warn!("content group startup backfill failed: {err:#}");
                        break;
                    },
                }
            }
        });
    }
    let moderation_store = Arc::new(
        PostgresControlRepository::connect_without_migrations(&config.database_url, None).await?,
    );
    let admin_client = AdminClient::new(config.admin_base_url, config.admin_token)?;
    let model: Arc<dyn AiReviewModel> = Arc::new(RigModelAdapter);
    let worker = ReviewWorker::new(
        store.clone(),
        Arc::clone(&moderation_store),
        admin_client.clone(),
        Arc::clone(&model),
    );
    let loop_controller = ReviewLoopController::new(store.clone(), worker.clone());
    if store.get_loop_state().await?.enabled {
        loop_controller.ensure_task();
    }
    let state = AppState {
        store,
        moderation_store,
        admin_client,
        worker,
        model,
        loop_controller,
    };
    let app = router(state);
    let listener = tokio::net::TcpListener::bind(bind)
        .await
        .with_context(|| format!("bind ai review API on {bind}"))?;
    tracing::info!("ai review API listening on http://{bind}");
    axum::serve(listener, app)
        .await
        .context("serve ai review API")
}

fn router(state: AppState) -> Router {
    Router::new()
        .route("/api/ai-review/health", get(health))
        .route("/api/ai-review/model-profiles", get(list_model_profiles).post(create_model_profile))
        .route(
            "/api/ai-review/model-profiles/{id}",
            patch(patch_model_profile).delete(delete_model_profile),
        )
        .route("/api/ai-review/model-profiles/probe-models", post(probe_provider_models))
        .route("/api/ai-review/model-profiles/{id}/test", post(test_model_profile))
        .route("/api/ai-review/model-profiles/{id}/models", get(list_provider_models))
        .route("/api/ai-review/prompts", get(list_prompts))
        .route("/api/ai-review/prompts/{slot}", patch(patch_prompt))
        .route(
            "/api/ai-review/moderation/keywords",
            get(list_moderation_keywords).post(import_moderation_keywords),
        )
        .route("/api/ai-review/moderation/keywords/{id}", delete(delete_moderation_keyword))
        .route(
            "/api/ai-review/moderation/allowlist",
            get(list_moderation_allowlist_keywords).post(import_moderation_allowlist_keywords),
        )
        .route(
            "/api/ai-review/moderation/allowlist/{id}",
            delete(delete_moderation_allowlist_keyword),
        )
        .route(
            "/api/ai-review/moderation/categories",
            get(list_moderation_categories).post(add_moderation_categories),
        )
        .route("/api/ai-review/moderation/categories/{code}", delete(delete_moderation_category))
        .route(
            "/api/ai-review/moderation/sessions/{id}/review",
            get(latest_session_review).post(review_moderation_session),
        )
        .route(
            "/api/ai-review/moderation/sessions/{id}/review-summary",
            get(latest_session_review_summary),
        )
        .route("/api/ai-review/moderation/extract-keywords", post(extract_moderation_keywords))
        .route("/api/ai-review/loop", get(get_loop_state).patch(patch_loop_state))
        .route("/api/ai-review/loop/start", post(start_loop))
        .route("/api/ai-review/loop/stop", post(stop_loop))
        .route("/api/ai-review/loop/run-once", post(run_loop_once))
        .route("/api/ai-review/runs", get(list_runs).post(start_run))
        .route("/api/ai-review/runs/{id}", get(get_run))
        .route("/api/ai-review/runs/{id}/items", get(list_run_items))
        .route("/api/ai-review/runs/{id}/cancel", post(cancel_run))
        .route("/api/ai-review/runs/{id}/events", get(list_events))
        .route("/api/ai-review/items/{id}", get(get_item_detail))
        .route("/api/ai-review/items/{id}/rollback", post(rollback_item))
        .route("/api/ai-review/items/{id}/import-keywords", post(import_item_keywords))
        .route("/api/ai-review/banned-sessions", get(list_banned_sessions))
        .route("/api/ai-review/banned-sessions/{id}/packet", get(get_banned_session_packet))
        .route("/api/ai-review/session-groups", get(list_session_groups))
        .route("/api/ai-review/session-groups/{group_key}/review", post(review_content_group))
        .with_state(state)
}

#[derive(Clone)]
struct AppState {
    store: AiReviewStore,
    moderation_store: Arc<PostgresControlRepository>,
    admin_client: AdminClient,
    worker: ReviewWorker,
    model: Arc<dyn AiReviewModel>,
    loop_controller: ReviewLoopController,
}

#[derive(Clone)]
struct ReviewLoopController {
    store: AiReviewStore,
    worker: ReviewWorker,
    task: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl ReviewLoopController {
    fn new(store: AiReviewStore, worker: ReviewWorker) -> Self {
        Self {
            store,
            worker,
            task: Arc::new(Mutex::new(None)),
        }
    }

    fn ensure_task(&self) {
        let Ok(mut task) = self.task.lock() else {
            tracing::warn!("ai review loop task mutex was poisoned");
            return;
        };
        if task.as_ref().is_some_and(|handle| !handle.is_finished()) {
            return;
        }
        let controller = self.clone();
        *task = Some(tokio::spawn(async move {
            controller.run_loop().await;
        }));
    }

    fn task_is_running(&self) -> bool {
        self.task
            .lock()
            .ok()
            .and_then(|task| task.as_ref().map(|handle| !handle.is_finished()))
            .unwrap_or(false)
    }

    async fn start(&self, patch: LoopSettingsPatch) -> anyhow::Result<ReviewLoopState> {
        let state = self
            .store
            .patch_loop_state(LoopSettingsPatch {
                enabled: Some(true),
                ..patch
            })
            .await?;
        self.ensure_task();
        Ok(state)
    }

    async fn stop(&self) -> anyhow::Result<ReviewLoopState> {
        self.store
            .patch_loop_state(LoopSettingsPatch {
                enabled: Some(false),
                ..LoopSettingsPatch::default()
            })
            .await?;
        match self.task.lock() {
            Ok(mut task) => {
                if let Some(handle) = task.take() {
                    handle.abort();
                }
            },
            Err(_) => tracing::warn!("ai review loop task mutex was poisoned"),
        }
        self.store.record_loop_tick(None, None, None, None).await
    }

    async fn run_once(&self) -> anyhow::Result<Option<ReviewRun>> {
        let state = self.store.get_loop_state().await?;
        self.tick(&state).await
    }

    async fn run_loop(&self) {
        let mut state_retry_delay = LOOP_STATE_RETRY_INITIAL_DELAY;
        loop {
            let state_result =
                tokio::time::timeout(LOOP_STATE_LOAD_TIMEOUT, self.store.get_loop_state())
                    .await
                    .unwrap_or_else(|_| {
                        Err(anyhow::anyhow!(
                            "load ai review loop state timed out after {}s",
                            LOOP_STATE_LOAD_TIMEOUT.as_secs()
                        ))
                    });
            let state = match loop_state_load_action(state_result) {
                LoopStateLoadAction::Run(state) => {
                    state_retry_delay = LOOP_STATE_RETRY_INITIAL_DELAY;
                    state
                },
                LoopStateLoadAction::Stop => break,
                LoopStateLoadAction::Retry(err) => {
                    tracing::warn!("load ai review loop state failed: {err:#}");
                    tokio::time::sleep(state_retry_delay).await;
                    state_retry_delay = next_loop_state_retry_delay(state_retry_delay);
                    continue;
                },
            };
            if let Err(err) = self.tick(&state).await {
                let next_tick = crate::time::now_ms() + state.interval_seconds * 1000;
                self.store
                    .record_loop_tick(None, None, Some(next_tick), Some(&err.to_string()))
                    .await
                    .ok();
            }
            tokio::time::sleep(Duration::from_secs(state.interval_seconds.max(5) as u64)).await;
        }
    }

    async fn tick(&self, state: &ReviewLoopState) -> anyhow::Result<Option<ReviewRun>> {
        let next_tick = crate::time::now_ms() + state.interval_seconds.max(5) * 1000;
        let request = RunRequest {
            model_profile_id: state.active_profile_id,
            status: MODERATION_SESSION_STATUS_BANNED.to_string(),
            search: String::new(),
            limit: state.batch_limit.clamp(1, 200) as usize,
            dry_run: false,
            rerun_reviewed: false,
        };
        let Some(run) = self.worker.start_batch_if_needed(request).await? else {
            self.store
                .record_loop_tick(None, None, Some(next_tick), None)
                .await?;
            return Ok(None);
        };
        self.store
            .record_loop_tick(Some(&run.id), Some(&run.id), None, None)
            .await?;
        self.wait_for_run(&run.id).await?;
        self.store
            .record_loop_tick(None, Some(&run.id), Some(next_tick), None)
            .await?;
        self.store.get_run(&run.id).await
    }

    async fn wait_for_run(&self, run_id: &str) -> anyhow::Result<()> {
        loop {
            let Some(run) = self.store.get_run(run_id).await? else {
                anyhow::bail!("ai review loop run {run_id} disappeared");
            };
            if run.status != "running" && run.status != "queued" {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(1500)).await;
        }
    }
}

enum LoopStateLoadAction {
    Run(ReviewLoopState),
    Stop,
    Retry(anyhow::Error),
}

fn loop_state_load_action(result: anyhow::Result<ReviewLoopState>) -> LoopStateLoadAction {
    match result {
        Ok(state) if state.enabled => LoopStateLoadAction::Run(state),
        Ok(_) => LoopStateLoadAction::Stop,
        Err(err) => LoopStateLoadAction::Retry(err),
    }
}

fn next_loop_state_retry_delay(current: Duration) -> Duration {
    current.saturating_mul(2).min(LOOP_STATE_RETRY_MAX_DELAY)
}

#[derive(Debug, Serialize)]
struct HealthResponse {
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'static str>,
}

async fn health(State(state): State<AppState>) -> Response {
    match tokio::time::timeout(Duration::from_secs(4), state.store.get_loop_state()).await {
        Ok(Ok(loop_state)) => {
            if loop_state.enabled && !state.loop_controller.task_is_running() {
                tracing::warn!("ai review database is healthy but the review loop is stopped");
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(HealthResponse {
                        ok: false,
                        error: Some("review loop stopped"),
                    }),
                )
                    .into_response();
            }
            Json(HealthResponse {
                ok: true,
                error: None,
            })
            .into_response()
        },
        Ok(Err(err)) => {
            tracing::warn!("ai review database health check failed: {err:#}");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(HealthResponse {
                    ok: false,
                    error: Some("database unavailable"),
                }),
            )
                .into_response()
        },
        Err(_) => {
            tracing::warn!("ai review database health check timed out");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(HealthResponse {
                    ok: false,
                    error: Some("database timeout"),
                }),
            )
                .into_response()
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn loop_state(enabled: bool) -> ReviewLoopState {
        ReviewLoopState {
            id: 1,
            enabled,
            interval_seconds: 60,
            batch_limit: 6,
            active_profile_id: None,
            current_run_id: None,
            last_run_id: None,
            last_tick_at_ms: None,
            next_tick_at_ms: None,
            last_error: None,
            created_at_ms: 0,
            updated_at_ms: 0,
        }
    }

    #[test]
    fn loop_state_database_failure_is_retryable() {
        assert!(matches!(
            loop_state_load_action(Err(anyhow::anyhow!("temporary database failure"))),
            LoopStateLoadAction::Retry(_)
        ));
    }

    #[test]
    fn loop_state_disabled_stops_the_task() {
        assert!(matches!(loop_state_load_action(Ok(loop_state(false))), LoopStateLoadAction::Stop));
    }

    #[test]
    fn loop_state_enabled_runs_the_next_tick() {
        assert!(matches!(
            loop_state_load_action(Ok(loop_state(true))),
            LoopStateLoadAction::Run(_)
        ));
    }

    #[test]
    fn loop_state_retry_delay_is_bounded() {
        let mut delay = LOOP_STATE_RETRY_INITIAL_DELAY;
        for _ in 0..10 {
            delay = next_loop_state_retry_delay(delay);
        }
        assert_eq!(delay, LOOP_STATE_RETRY_MAX_DELAY);
    }
}

async fn list_model_profiles(State(state): State<AppState>) -> Result<Response, ApiError> {
    Ok(Json(state.store.list_model_profiles().await?).into_response())
}

async fn create_model_profile(
    State(state): State<AppState>,
    Json(input): Json<NewModelProfile>,
) -> Result<Response, ApiError> {
    Ok(Json(state.store.create_model_profile(input).await?).into_response())
}

async fn patch_model_profile(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Json(input): Json<ModelProfilePatch>,
) -> Result<Response, ApiError> {
    match state.store.patch_model_profile(id, input).await? {
        Some(profile) => Ok(Json(profile).into_response()),
        None => Err(ApiError::not_found("model profile not found")),
    }
}

async fn delete_model_profile(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Response, ApiError> {
    match state.store.delete_model_profile(id).await? {
        Ok(Some(profile)) => {
            Ok(Json(json!({ "deleted": true, "profile": profile })).into_response())
        },
        Ok(None) => Err(ApiError::not_found("model profile not found")),
        Err(rejection) => Err(ApiError::bad_request(rejection.to_string())),
    }
}

async fn probe_provider_models(
    State(state): State<AppState>,
    Json(input): Json<ModelProbeRequest>,
) -> Result<Response, ApiError> {
    let input_api_key = input
        .api_key
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let stored_api_key = if input_api_key.is_none() {
        match input.model_profile_id {
            Some(id) => {
                state
                    .store
                    .get_model_profile(id)
                    .await?
                    .ok_or_else(|| ApiError::not_found("model profile not found"))?
                    .api_key
            },
            None => None,
        }
    } else {
        None
    };
    let api_key = input_api_key.or(stored_api_key);
    let profile = ModelProfile {
        id: 0,
        name: "probe".to_string(),
        provider: input.provider,
        base_url: input.base_url,
        model: "probe".to_string(),
        api_key_env: input.api_key_env,
        has_api_key: api_key.is_some(),
        api_key,
        temperature: Some(0.0),
        max_tokens: Some(1024),
        timeout_ms: 120000,
        is_default: false,
        disabled: false,
        last_test_status: None,
        last_test_latency_ms: None,
        last_test_error: None,
        last_tested_at_ms: None,
        created_at_ms: 0,
        updated_at_ms: 0,
    };
    Ok(Json(state.model.list_models(&profile).await?).into_response())
}

async fn test_model_profile(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Response, ApiError> {
    let profile = state
        .store
        .get_model_profile(id)
        .await?
        .ok_or_else(|| ApiError::not_found("model profile not found"))?;
    let probe = state
        .store
        .prompt_content(crate::prompt::PROMPT_SLOT_PROBE, MODEL_PROFILE_COMPLETION_PROBE_PROMPT)
        .await?;
    let started = std::time::Instant::now();
    // Reuse the same readiness check (list -> membership -> completion probe)
    // the run gate uses, so the two paths cannot drift on the provider contract.
    let result =
        crate::worker::validate_profile_model_ready(state.model.as_ref(), &profile, &probe).await;
    match result {
        Ok(models) => {
            let latency = started.elapsed().as_millis().min(i64::MAX as u128) as i64;
            state
                .store
                .record_model_profile_test(id, "ok", Some(latency), None)
                .await?;
            Ok(Json(json!({ "ok": true, "latency_ms": latency, "models": models })).into_response())
        },
        Err(err) => {
            let message = err.to_string();
            state
                .store
                .record_model_profile_test(id, "error", None, Some(&message))
                .await?;
            Err(ApiError::bad_request(message))
        },
    }
}

async fn list_provider_models(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Response, ApiError> {
    let profile = state
        .store
        .get_model_profile(id)
        .await?
        .ok_or_else(|| ApiError::not_found("model profile not found"))?;
    Ok(Json(state.model.list_models(&profile).await?).into_response())
}

async fn list_prompts(State(state): State<AppState>) -> Result<Response, ApiError> {
    Ok(Json(state.store.list_prompts().await?).into_response())
}

#[derive(Debug, Deserialize)]
struct PromptPatch {
    content: String,
}

async fn patch_prompt(
    State(state): State<AppState>,
    Path(slot): Path<String>,
    Json(input): Json<PromptPatch>,
) -> Result<Response, ApiError> {
    match state
        .store
        .update_prompt(&slot, &input.content, "console")
        .await?
    {
        Some(prompt) => Ok(Json(prompt).into_response()),
        None => Err(ApiError::not_found("prompt not found")),
    }
}

#[derive(Debug, Deserialize)]
struct KeywordsQuery {
    limit: Option<usize>,
    offset: Option<usize>,
    q: Option<String>,
}

async fn list_moderation_keywords(
    State(state): State<AppState>,
    Query(query): Query<KeywordsQuery>,
) -> Result<Response, ApiError> {
    let value = state
        .admin_client
        .list_keywords(
            query.limit.unwrap_or(50).clamp(1, 200),
            query.offset.unwrap_or(0),
            query.q.as_deref().unwrap_or("").trim(),
        )
        .await?;
    Ok(Json(value).into_response())
}

#[derive(Debug, Deserialize)]
struct ImportKeywordsBody {
    content: String,
    #[serde(default)]
    format: Option<String>,
    #[serde(default)]
    note: Option<String>,
    #[serde(default)]
    categories: Vec<String>,
}

async fn import_moderation_keywords(
    State(state): State<AppState>,
    Json(body): Json<ImportKeywordsBody>,
) -> Result<Response, ApiError> {
    if body.content.trim().is_empty() {
        return Err(ApiError::bad_request("no keyword content to import"));
    }
    let value = state
        .admin_client
        .import_keywords(
            &body.content,
            body.format.as_deref().unwrap_or("txt"),
            body.note.as_deref().filter(|note| !note.trim().is_empty()),
            &body.categories,
        )
        .await?;
    Ok(Json(value).into_response())
}

async fn delete_moderation_keyword(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Response, ApiError> {
    state.admin_client.delete_keyword(id).await?;
    Ok(Json(json!({ "deleted": true })).into_response())
}

async fn list_moderation_allowlist_keywords(
    State(state): State<AppState>,
    Query(query): Query<KeywordsQuery>,
) -> Result<Response, ApiError> {
    let value = state
        .admin_client
        .list_allowlist_keywords(
            query.limit.unwrap_or(50).clamp(1, 200),
            query.offset.unwrap_or(0),
            query.q.as_deref().unwrap_or("").trim(),
        )
        .await?;
    Ok(Json(value).into_response())
}

#[derive(Debug, Deserialize)]
struct ImportAllowlistKeywordsBody {
    content: String,
    #[serde(default)]
    format: Option<String>,
    #[serde(default)]
    note: Option<String>,
}

async fn import_moderation_allowlist_keywords(
    State(state): State<AppState>,
    Json(body): Json<ImportAllowlistKeywordsBody>,
) -> Result<Response, ApiError> {
    if body.content.trim().is_empty() {
        return Err(ApiError::bad_request("no allowlist content to import"));
    }
    let value = state
        .admin_client
        .import_allowlist_keywords(
            &body.content,
            body.format.as_deref().unwrap_or("txt"),
            body.note.as_deref().filter(|note| !note.trim().is_empty()),
        )
        .await?;
    Ok(Json(value).into_response())
}

async fn delete_moderation_allowlist_keyword(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Response, ApiError> {
    state.admin_client.delete_allowlist_keyword(id).await?;
    Ok(Json(json!({ "deleted": true })).into_response())
}

async fn list_moderation_categories(State(state): State<AppState>) -> Result<Response, ApiError> {
    Ok(Json(state.admin_client.list_categories().await?).into_response())
}

async fn add_moderation_categories(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<Response, ApiError> {
    Ok(Json(state.admin_client.add_categories(&body).await?).into_response())
}

async fn delete_moderation_category(
    State(state): State<AppState>,
    Path(code): Path<String>,
) -> Result<Response, ApiError> {
    state.admin_client.delete_category(&code).await?;
    Ok(Json(json!({ "deleted": true })).into_response())
}

#[derive(Debug, Deserialize)]
struct SessionReviewBody {
    banned: bool,
    #[serde(default)]
    note: Option<String>,
}

/// Return the latest AI-review item for a session, or `null` if never reviewed.
async fn latest_session_review(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Response, ApiError> {
    Ok(Json(state.store.latest_review_item_by_session(id).await?).into_response())
}

/// Return the latest lightweight AI-review summary for a session, or `null` if
/// never reviewed.
async fn latest_session_review_summary(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Response, ApiError> {
    Ok(Json(
        state
            .store
            .latest_review_item_summary_by_session(id)
            .await?,
    )
    .into_response())
}

/// Manually ban / unban a session (operator review). Notes are prefixed
/// `manual:` so the review-state facets can tell them from AI reviews.
async fn review_moderation_session(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Json(body): Json<SessionReviewBody>,
) -> Result<Response, ApiError> {
    let note = body
        .note
        .as_deref()
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .map(|n| format!("manual: {n}"));
    state
        .admin_client
        .review_session(id, body.banned, note.as_deref())
        .await?;
    Ok(Json(json!({ "reviewed": true, "banned": body.banned })).into_response())
}

#[derive(Debug, Deserialize)]
struct ExtractKeywordsBody {
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    banned_session_id: Option<i64>,
    #[serde(default)]
    model_profile_id: Option<i64>,
}

/// Ask the configured model to propose high-risk keywords from provided content
/// (free text or a banned session's captured request) for operator review.
async fn extract_moderation_keywords(
    State(state): State<AppState>,
    Json(body): Json<ExtractKeywordsBody>,
) -> Result<Response, ApiError> {
    let content = match body.banned_session_id {
        Some(id) => {
            let detail = state
                .moderation_store
                .get_moderation_banned_session(id)
                .await?
                .ok_or_else(|| ApiError::not_found("banned session not found"))?;
            build_review_packet(&detail).review_text
        },
        None => body.text.unwrap_or_default(),
    };
    let content: String = content.chars().take(EXTRACTION_MAX_CONTENT_CHARS).collect();
    if content.trim().is_empty() {
        return Err(ApiError::bad_request("no content to analyze"));
    }
    let profile = match body.model_profile_id {
        Some(id) => state
            .store
            .get_model_profile(id)
            .await?
            .ok_or_else(|| ApiError::not_found("model profile not found"))?,
        None => state.store.default_model_profile().await?,
    };
    let category_codes = category_codes(
        &state
            .admin_client
            .list_categories()
            .await
            .unwrap_or(Value::Null),
    );
    let template = state
        .store
        .prompt_content(
            crate::prompt::PROMPT_SLOT_EXTRACTION,
            crate::prompt::KEYWORD_EXTRACTION_DEFAULT,
        )
        .await?;
    let user_prompt = crate::prompt::build_extraction_prompt(&template, &content, &category_codes);
    let raw = crate::model::extract_text(
        &profile,
        "You extract moderation keywords and return only valid JSON, no markdown.",
        &user_prompt,
    )
    .await?;
    Ok(Json(json!({
        "candidates": parse_extracted_keywords(&raw),
        "model": profile.model,
        "raw_response": raw,
    }))
    .into_response())
}

const EXTRACTION_MAX_CONTENT_CHARS: usize = 20_000;

fn category_codes(value: &Value) -> Vec<String> {
    value
        .get("categories")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|c| c.get("code").and_then(Value::as_str).map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// Leniently parse the model's extraction output (tolerating markdown fences /
/// prose around a JSON array) into normalized candidate objects.
fn parse_extracted_keywords(raw: &str) -> Vec<Value> {
    let Some(end) = raw.rfind(']') else {
        return Vec::new();
    };
    // Try each '[' from the left; the first that parses as a JSON array wins,
    // tolerating prose or a bracketed token appearing before the real array.
    let mut parsed: Vec<Value> = Vec::new();
    let mut from = 0;
    while from <= end {
        let Some(rel) = raw[from..=end].find('[') else {
            break;
        };
        let start = from + rel;
        if let Ok(list) = serde_json::from_str::<Vec<Value>>(&raw[start..=end]) {
            parsed = list;
            break;
        }
        from = start + 1;
    }
    parsed
        .into_iter()
        .filter_map(|item| {
            let keyword = item
                .get("keyword")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim()
                .to_string();
            if keyword.is_empty() {
                return None;
            }
            let categories: Vec<String> = item
                .get("categories")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            let severity = item
                .get("severity")
                .and_then(Value::as_str)
                .unwrap_or("medium")
                .to_string();
            let rationale = item
                .get("rationale")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            Some(json!({
                "keyword": keyword,
                "categories": categories,
                "severity": severity,
                "rationale": rationale,
            }))
        })
        .collect()
}

async fn get_loop_state(State(state): State<AppState>) -> Result<Response, ApiError> {
    Ok(Json(state.store.get_loop_state().await?).into_response())
}

async fn patch_loop_state(
    State(state): State<AppState>,
    Json(input): Json<LoopSettingsPatch>,
) -> Result<Response, ApiError> {
    let next = state.store.patch_loop_state(input).await?;
    if next.enabled {
        state.loop_controller.ensure_task();
    }
    Ok(Json(next).into_response())
}

async fn start_loop(
    State(state): State<AppState>,
    Json(input): Json<LoopSettingsPatch>,
) -> Result<Response, ApiError> {
    Ok(Json(state.loop_controller.start(input).await?).into_response())
}

async fn stop_loop(State(state): State<AppState>) -> Result<Response, ApiError> {
    Ok(Json(state.loop_controller.stop().await?).into_response())
}

async fn run_loop_once(State(state): State<AppState>) -> Result<Response, ApiError> {
    Ok(Json(json!({ "run": state.loop_controller.run_once().await? })).into_response())
}

#[derive(Debug, Deserialize)]
struct RunsQuery {
    limit: Option<usize>,
}

async fn list_runs(
    State(state): State<AppState>,
    Query(query): Query<RunsQuery>,
) -> Result<Response, ApiError> {
    Ok(Json(
        state
            .store
            .list_runs(query.limit.unwrap_or(50).clamp(1, 200))
            .await?,
    )
    .into_response())
}

async fn start_run(
    State(state): State<AppState>,
    Json(input): Json<RunRequest>,
) -> Result<Response, ApiError> {
    match state.worker.start_batch(input).await {
        Ok(run) => Ok(Json(run).into_response()),
        Err(err) if err.downcast_ref::<RunStartValidationError>().is_some() => {
            Err(ApiError::bad_request(err.to_string()))
        },
        Err(err) => Err(err.into()),
    }
}

#[derive(Debug, Serialize)]
struct RunDetail {
    run: ReviewRun,
    items: Vec<ReviewItem>,
}

async fn get_run(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let run = state
        .store
        .get_run(&id)
        .await?
        .ok_or_else(|| ApiError::not_found("run not found"))?;
    let items = state.store.list_items(&id).await?;
    Ok(Json(RunDetail {
        run,
        items,
    })
    .into_response())
}

async fn list_run_items(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    if state.store.get_run(&id).await?.is_none() {
        return Err(ApiError::not_found("run not found"));
    }
    let items: Vec<ReviewItemSummary> = state.store.list_item_summaries(&id).await?;
    Ok(Json(items).into_response())
}

async fn get_item_detail(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let item = state
        .store
        .get_item(&id)
        .await?
        .ok_or_else(|| ApiError::not_found("review item not found"))?;
    Ok(Json(item).into_response())
}

async fn cancel_run(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    state.store.cancel_run(&id).await?;
    Ok(Json(json!({ "cancelled": true })).into_response())
}

#[derive(Debug, Deserialize)]
struct EventsQuery {
    after_id: Option<i64>,
}

async fn list_events(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<EventsQuery>,
) -> Result<Response, ApiError> {
    let events: Vec<ReviewEvent> = state
        .store
        .list_events(&id, query.after_id.unwrap_or(0))
        .await?;
    Ok(Json(events).into_response())
}

async fn rollback_item(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let item = state
        .store
        .get_item(&id)
        .await?
        .ok_or_else(|| ApiError::not_found("review item not found"))?;
    if item.item_status != "action_applied" {
        return Err(ApiError::bad_request("only applied review actions can be rolled back"));
    }
    if item.rolled_back_at_ms.is_some() {
        return Err(ApiError::bad_request("review item was already rolled back"));
    }
    let Some(decision) = item.decision.as_deref() else {
        return Err(ApiError::bad_request("review item has no decision"));
    };
    let (banned, rollback_status) = match decision {
        "unban" => (true, "banned"),
        "keep_banned" => (false, "unbanned"),
        _ => return Err(ApiError::bad_request("review item decision cannot be rolled back")),
    };
    let note = format!(
        "ai-review rollback: item_id={}; hit_key={}; original_decision={}",
        item.id, item.hit_key, decision
    );
    state
        .admin_client
        .review_session(item.banned_session_id, banned, Some(&note))
        .await?;
    state
        .store
        .record_item_rollback(&item.id, rollback_status, &note)
        .await?;
    state
        .store
        .add_event(
            &item.run_id,
            Some(&item.id),
            "action_rolled_back",
            "warn",
            &note,
            &json!({ "rollback_status": rollback_status }),
        )
        .await?;
    Ok(Json(
        state
            .store
            .get_item(&id)
            .await?
            .ok_or_else(|| ApiError::not_found("review item not found"))?,
    )
    .into_response())
}

#[derive(Debug, Deserialize)]
struct KeywordImportCandidateInput {
    keyword: String,
    #[serde(default)]
    categories: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct KeywordImportRequest {
    candidates: Vec<KeywordImportCandidateInput>,
}

async fn moderation_keyword_set(
    store: &PostgresControlRepository,
) -> anyhow::Result<HashSet<String>> {
    Ok(store
        .list_moderation_keywords()
        .await?
        .into_iter()
        .map(|keyword| keyword.keyword)
        .collect())
}

async fn import_item_keywords(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<KeywordImportRequest>,
) -> Result<Response, ApiError> {
    let item = state
        .store
        .get_item(&id)
        .await?
        .ok_or_else(|| ApiError::not_found("review item not found"))?;
    let mut grouped = BTreeMap::<Vec<String>, Vec<String>>::new();
    let mut requested_keywords = HashSet::new();
    for candidate in input.candidates {
        let keyword = llm_access_core::moderation::normalize_moderation_text(&candidate.keyword);
        if keyword.is_empty() {
            continue;
        }
        let mut categories = candidate
            .categories
            .into_iter()
            .map(|category| category.trim().to_string())
            .filter(|category| !category.is_empty())
            .collect::<Vec<_>>();
        categories.sort();
        categories.dedup();
        requested_keywords.insert(keyword.clone());
        grouped.entry(categories).or_default().push(keyword);
    }
    if grouped.is_empty() {
        return Err(ApiError::bad_request("no keyword candidates to import"));
    }
    let before_keywords = moderation_keyword_set(state.moderation_store.as_ref()).await?;
    let mut duplicate_count = 0usize;
    let mut inserted_count = 0usize;
    for (categories, mut keywords) in grouped {
        keywords.sort();
        keywords.dedup();
        let note = format!("ai-review manual keyword import for hit_key={}", item.hit_key);
        let outcome = state
            .admin_client
            .add_keywords(&keywords, &categories, Some(&note))
            .await?;
        duplicate_count += outcome.duplicates;
        inserted_count += outcome.inserted;
    }
    let after_keywords = moderation_keyword_set(state.moderation_store.as_ref()).await?;
    let mut inserted_keywords: Vec<String> = after_keywords
        .difference(&before_keywords)
        .filter(|keyword| requested_keywords.contains(keyword.as_str()))
        .cloned()
        .collect();
    inserted_keywords.sort();
    if inserted_keywords.len() != inserted_count {
        tracing::warn!(
            hit_key = %item.hit_key,
            inserted_count,
            resolved_keywords = inserted_keywords.len(),
            "manual keyword import count did not match resolved inserted keywords"
        );
        inserted_keywords.clear();
    }
    let summary = format!(
        "manual keyword import: inserted {}, {} duplicate(s) skipped",
        inserted_count, duplicate_count
    );
    state
        .store
        .record_keyword_import(&item.id, &inserted_keywords, &summary, None)
        .await?;
    if inserted_count > 0 {
        state
            .store
            .increment_run_counter(
                &item.run_id,
                crate::db::RunCounter::KeywordsInserted(inserted_count as i64),
            )
            .await?;
    }
    state
        .store
        .add_event(
            &item.run_id,
            Some(&item.id),
            "keywords_imported",
            "info",
            &summary,
            &json!({
                "inserted_count": inserted_count,
                "inserted_keywords": inserted_keywords,
                "duplicates": duplicate_count,
            }),
        )
        .await?;
    Ok(Json(
        state
            .store
            .get_item(&id)
            .await?
            .ok_or_else(|| ApiError::not_found("review item not found"))?,
    )
    .into_response())
}

#[derive(Debug, Deserialize)]
struct BannedSessionsQuery {
    status: Option<String>,
    search: Option<String>,
    reviewed: Option<String>,
    /// Optional exact content-group key to drill into one group's members.
    group: Option<String>,
    order: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
}

async fn list_banned_sessions(
    State(state): State<AppState>,
    Query(query): Query<BannedSessionsQuery>,
) -> Result<Response, ApiError> {
    let status = query
        .status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(MODERATION_SESSION_STATUS_BANNED)
        .to_string();
    let search = query.search.unwrap_or_default();
    let reviewed = query.reviewed.as_deref().unwrap_or("all").to_string();
    let group = query.group.unwrap_or_default();
    let order_asc = query.order.as_deref() == Some("asc");
    let limit = query.limit.unwrap_or(100).clamp(1, 200);
    let offset = query.offset.unwrap_or(0);
    let (sessions, total) = state
        .store
        .list_banned_sessions_with_review(
            &status,
            &search,
            &reviewed,
            &group,
            order_asc,
            limit as i64,
            offset as i64,
        )
        .await?;
    let has_more = offset + sessions.len() < total as usize;
    Ok(Json(json!({
        "sessions": sessions,
        "total": total,
        "limit": limit,
        "offset": offset,
        "has_more": has_more,
    }))
    .into_response())
}

#[derive(Debug, Deserialize)]
struct SessionGroupsQuery {
    status: Option<String>,
    search: Option<String>,
    reviewed: Option<String>,
    order: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
}

async fn list_session_groups(
    State(state): State<AppState>,
    Query(query): Query<SessionGroupsQuery>,
) -> Result<Response, ApiError> {
    let status = query
        .status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(MODERATION_SESSION_STATUS_BANNED)
        .to_string();
    let search = query.search.unwrap_or_default();
    let reviewed = query.reviewed.as_deref().unwrap_or("all").to_string();
    let order_asc = query.order.as_deref() == Some("asc");
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let offset = query.offset.unwrap_or(0);
    let (groups, total) = state
        .store
        .list_session_groups(&status, &search, &reviewed, order_asc, limit as i64, offset as i64)
        .await?;
    let has_more = offset + groups.len() < total as usize;
    Ok(Json(json!({
        "groups": groups,
        "total": total,
        "limit": limit,
        "offset": offset,
        "has_more": has_more,
    }))
    .into_response())
}

#[derive(Debug, Deserialize)]
struct ContentGroupReviewBody {
    banned: bool,
    note: Option<String>,
}

/// Manually review a whole content group at once. Unban only needs currently
/// banned members; re-ban restores all members in the group.
async fn review_content_group(
    State(state): State<AppState>,
    Path(group_key): Path<String>,
    Json(body): Json<ContentGroupReviewBody>,
) -> Result<Response, ApiError> {
    if group_key.trim().is_empty() {
        return Err(ApiError::bad_request("content group key is required"));
    }
    let note = body.note.filter(|value| !value.trim().is_empty());
    let note = match note {
        Some(text) => Some(format!("manual: {text}")),
        None => Some("manual: group review".to_string()),
    };
    // Manual group review has no representative to exclude (exclude=None), so it
    // may restore already-unbanned members on a re-ban. Shares the worker's
    // 404-fallback contract so the two paths cannot drift.
    let updated = state
        .worker
        .review_content_group_with_legacy_fallback(&group_key, body.banned, note.as_deref(), None)
        .await?;
    Ok(Json(json!({ "updated": updated, "banned": body.banned })).into_response())
}

async fn get_banned_session_packet(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Response, ApiError> {
    let detail = state
        .moderation_store
        .get_moderation_banned_session(id)
        .await?
        .ok_or_else(|| ApiError::not_found("banned session not found"))?;
    Ok(Json(build_review_packet(&detail)).into_response())
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: message.into(),
        }
    }

    fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(value: anyhow::Error) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: value.to_string(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(json!({
                "error": self.message,
            })),
        )
            .into_response()
    }
}
