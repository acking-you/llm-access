use std::collections::BTreeMap;

use axum::{http::StatusCode, response::Response};
use llm_access_kiro::anthropic::{
    converter::{normalize_request_system_identity_for_profile, KiroRequestProfile},
    preflight::{preprocess_messages_request, PreprocessedMessagesRequest},
    types::{MessagesRequest, SystemMessage},
};
use serde_json::Value;

use super::kiro_error::kiro_json_error;

pub(super) struct DirectAnthropicPreparedPayload {
    pub(super) original_model: String,
    pub(super) effective_model: String,
    pub(super) authoritative_target: bool,
    pub(super) model_profile: Option<String>,
    pub(super) model_profile_prompt_sha256: Option<String>,
    pub(super) preflight: PreprocessedMessagesRequest,
}

pub(super) fn prepare_direct_anthropic_payload(
    body: &[u8],
    registry: &crate::kiro_models::KiroModelRegistry,
) -> Result<DirectAnthropicPreparedPayload, DirectAnthropicPayloadError> {
    let raw = serde_json::from_slice::<Value>(body)
        .map_err(|_| DirectAnthropicPayloadError::InvalidPayload)?;
    let original_model = raw
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or(DirectAnthropicPayloadError::MissingModel)?
        .to_string();
    let mut request = serde_json::from_value::<MessagesRequest>(raw)
        .map_err(|_| DirectAnthropicPayloadError::InvalidPayload)?;
    let managed = registry.resolve(&original_model);
    if managed.as_ref().is_some_and(|model| !model.enabled) {
        return Err(DirectAnthropicPayloadError::DisabledModel(original_model));
    }
    let request_profile = managed
        .as_ref()
        .filter(|model| model.overridden || !model.builtin)
        .map(|model| KiroRequestProfile {
            system_prompt: model.system_prompt.clone(),
            public_model_id: Some(model.model_id.clone()),
            public_model_name: Some(model.display_name.clone()),
        });
    if let Some(profile) = request_profile.as_ref() {
        normalize_request_system_identity_for_profile(&mut request, profile);
    }
    let authoritative_target = managed
        .as_ref()
        .is_some_and(|model| model.authoritative_target);
    if let Some(model) = managed.as_ref().filter(|_| authoritative_target) {
        request.model.clone_from(&model.target_model_id);
    }
    if let Some(prompt) = request_profile
        .as_ref()
        .and_then(|profile| profile.system_prompt.as_ref())
    {
        request
            .system
            .get_or_insert_with(Vec::new)
            .push(SystemMessage {
                text: prompt.clone(),
            });
    }
    let effective_model = request.model.clone();
    let preflight = preprocess_messages_request(&request)
        .map_err(|err| DirectAnthropicPayloadError::InvalidRequest(err.to_string()))?;

    Ok(DirectAnthropicPreparedPayload {
        original_model,
        effective_model,
        authoritative_target,
        model_profile: request_profile.and_then(|profile| profile.public_model_id),
        model_profile_prompt_sha256: managed
            .as_ref()
            .and_then(|model| model.system_prompt_sha256()),
        preflight,
    })
}

#[derive(Debug)]
pub(super) enum DirectAnthropicPayloadError {
    InvalidPayload,
    MissingModel,
    DisabledModel(String),
    InvalidRequest(String),
}

impl DirectAnthropicPayloadError {
    pub(super) fn into_response(self) -> Response {
        match self {
            Self::InvalidPayload => kiro_json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "request body must be a valid Anthropic messages JSON payload",
            ),
            Self::MissingModel => kiro_json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "model is required",
            ),
            Self::DisabledModel(model) => kiro_json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                &format!("model `{model}` is disabled"),
            ),
            Self::InvalidRequest(message) => {
                kiro_json_error(StatusCode::BAD_REQUEST, "invalid_request_error", &message)
            },
        }
    }
}

fn apply_model_mapping_to_request(
    model_name_map_json: &str,
    payload: &mut MessagesRequest,
) -> anyhow::Result<Option<String>> {
    let trimmed = model_name_map_json.trim();
    if trimmed.is_empty() || trimmed == "{}" {
        return Ok(None);
    }
    let map = serde_json::from_str::<BTreeMap<String, String>>(trimmed)?;
    let Some(target) = map.get(&payload.model).cloned() else {
        return Ok(None);
    };
    if target == payload.model {
        return Ok(None);
    }
    payload.model = target.clone();
    Ok(Some(target))
}

pub(super) fn build_route_payload(
    model_name_map_json: &str,
    payload: &MessagesRequest,
) -> anyhow::Result<(MessagesRequest, Option<String>)> {
    let mut route_payload = payload.clone();
    let mapped_model = apply_model_mapping_to_request(model_name_map_json, &mut route_payload)?;
    Ok((route_payload, mapped_model))
}
