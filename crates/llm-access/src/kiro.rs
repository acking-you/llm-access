//! Kiro local endpoints.

use axum::{
    extract::{Json as JsonExtractor, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use llm_access_kiro::anthropic::{
    count_tokens_response,
    types::{CountTokensRequest, ErrorResponse, SystemMessage},
};

use crate::HttpState;

/// Return the local managed Kiro model catalog for the unauthenticated admin
/// handoff.
pub(crate) async fn get_models(State(state): State<HttpState>) -> impl IntoResponse {
    Json(state.kiro_model_registry.public_models_response())
}

/// Estimate input tokens for a Kiro Anthropic-compatible request.
pub(crate) async fn count_tokens(
    State(state): State<HttpState>,
    JsonExtractor(mut payload): JsonExtractor<CountTokensRequest>,
) -> Response {
    let mut value = serde_json::to_value(&payload).expect("token request JSON");
    if llm_access_core::client_instructions::normalize(&mut value).changed() {
        payload = serde_json::from_value(value).expect("normalized token request");
    }
    if let Some(model) = state.kiro_model_registry.resolve(&payload.model) {
        if !model.enabled {
            return (
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse::new(
                    "invalid_request_error",
                    format!("model `{}` is disabled", payload.model),
                )),
            )
                .into_response();
        }
        if model.authoritative_target {
            payload.model.clone_from(&model.target_model_id);
        }
        if let Some(prompt) = model.system_prompt.as_deref() {
            payload
                .system
                .get_or_insert_with(Vec::new)
                .push(SystemMessage {
                    text: prompt.to_string(),
                });
        }
        let mut counted = count_tokens_response(payload);
        counted.input_tokens = model
            .system_prompt_token_offset_policy()
            .apply_i32(counted.input_tokens);
        return Json(counted).into_response();
    }
    Json(count_tokens_response(payload)).into_response()
}
