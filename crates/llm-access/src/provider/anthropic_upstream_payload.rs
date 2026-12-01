use std::collections::BTreeMap;

use axum::{http::StatusCode, response::Response};
use llm_access_kiro::anthropic::{
    converter::{model_effort_alias, KiroRequestProfile},
    preflight::{preprocess_messages_request_async, PreprocessedMessagesRequest},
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
    pub(super) guard_request: MessagesRequest,
    pub(super) preflight: PreprocessedMessagesRequest,
}

pub(super) async fn prepare_direct_anthropic_payload(
    body: &[u8],
    registry: &crate::kiro_models::KiroModelRegistry,
    mode: llm_access_core::store::KeyReasoningMode,
    effort: llm_access_core::store::KeyReasoningEffort,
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
    let guard_request = request.clone();
    let managed = registry.resolve(&original_model);
    if managed.as_ref().is_some_and(|model| !model.enabled) {
        return Err(DirectAnthropicPayloadError::DisabledModel(original_model));
    }
    let request_profile = managed
        .as_ref()
        .filter(|model| model.overridden || !model.builtin)
        .map(|model| KiroRequestProfile {
            upstream_model_id: None,
            system_prompt: model.system_prompt.clone(),
            public_model_id: Some(model.model_id.clone()),
            public_model_name: Some(model.display_name.clone()),
        });
    let authoritative_target = managed
        .as_ref()
        .is_some_and(|model| model.authoritative_target);
    if let Some(model) = managed.as_ref().filter(|_| authoritative_target) {
        request.model.clone_from(&model.target_model_id);
    }
    super::kiro_model::apply_kiro_requested_effort(&mut request, &original_model);
    super::kiro_model::apply_kiro_key_reasoning(&mut request, mode, effort);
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
    let preflight = preprocess_messages_request_async(&request)
        .await
        .map_err(|err| DirectAnthropicPayloadError::InvalidRequest(err.to_string()))?;

    Ok(DirectAnthropicPreparedPayload {
        original_model,
        effective_model,
        authoritative_target,
        model_profile: request_profile.and_then(|profile| profile.public_model_id),
        model_profile_prompt_sha256: managed
            .as_ref()
            .and_then(|model| model.system_prompt_sha256()),
        guard_request,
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
    if route_payload
        .thinking
        .as_ref()
        .is_some_and(|thinking| thinking.thinking_type == "enabled")
    {
        let model = route_payload
            .model
            .trim()
            .to_ascii_lowercase()
            .replace('.', "-");
        let base = model_effort_alias(&model).map_or(model.as_str(), |(base, _)| base);
        if matches!(
            base.strip_suffix("-thinking").unwrap_or(base),
            "claude-opus-4-6"
                | "claude-opus-4-7"
                | "claude-opus-4-8"
                | "claude-sonnet-4-6"
                | "claude-opus-5"
                | "claude-opus-5-5"
                | "claude-sonnet-5"
                | "claude-sonnet-5-5"
                | "claude-haiku-5-5"
                | "claude-fable-5"
                | "claude-fable-5-1"
                | "claude-fable-5-2"
                | "claude-mythos-5"
                | "claude-mythos-5-1"
                | "claude-mythos-5-2"
                | "claude-mythos-preview"
        ) {
            super::kiro_model::translate_kiro_thinking_budget(&mut route_payload, None);
        }
    }
    Ok((route_payload, mapped_model))
}


#[cfg(test)]
mod tests {
    use llm_access_core::store::{KeyReasoningEffort, KeyReasoningMode};
    use serde_json::{json, Value};

    use super::{build_route_payload, prepare_direct_anthropic_payload};

    #[tokio::test]
    async fn direct_channel_applies_key_policy_without_changing_guard_input() {
        let cases = [
            (KeyReasoningMode::Default, json!({}), json!({"type":"adaptive"}), json!("medium")),
            (
                KeyReasoningMode::Default,
                json!({"thinking":{"type":"disabled"}}),
                json!({"type":"disabled"}),
                Value::Null,
            ),
            (
                KeyReasoningMode::Default,
                json!({"thinking":{"type":"enabled","budget_tokens":8192}}),
                json!({"type":"adaptive"}),
                json!("medium"),
            ),
            (
                KeyReasoningMode::Default,
                json!({"thinking":{"type":"adaptive","display":"summarized"},"output_config":{"effort":"high"}}),
                json!({"type":"adaptive","display":"summarized"}),
                json!("high"),
            ),
            (KeyReasoningMode::Passthrough, json!({}), Value::Null, Value::Null),
            (
                KeyReasoningMode::Passthrough,
                json!({"output_config":{"effort":"low"}}),
                Value::Null,
                json!("low"),
            ),
            (
                KeyReasoningMode::Force,
                json!({"thinking":{"type":"disabled"},"output_config":{"effort":"high"}}),
                json!({"type":"adaptive"}),
                json!("medium"),
            ),
        ];
        for (mode, overrides, thinking, effort) in cases {
            let mut request = json!({
                "model":"claude-opus-4-7", "max_tokens":128,
                "messages":[{"role":"user","content":"hello"}]
            });
            request
                .as_object_mut()
                .expect("request object")
                .extend(overrides.as_object().expect("overrides object").clone());
            let prepared = prepare_direct_anthropic_payload(
                request.to_string().as_bytes(),
                &crate::kiro_models::KiroModelRegistry::default(),
                mode,
                KeyReasoningEffort::Medium,
            )
            .await
            .expect("prepared request");
            let guard = serde_json::to_value(prepared.guard_request).expect("guard JSON");
            assert_eq!(guard["thinking"], request["thinking"]);
            assert_eq!(guard["output_config"], request["output_config"]);
            let (route, _) =
                build_route_payload("{}", &prepared.preflight.request).expect("route payload");
            let wire = serde_json::to_value(route).expect("wire JSON");
            assert_eq!(wire["thinking"], thinking, "mode={mode:?}, request={request}");
            assert_eq!(wire["output_config"]["effort"], effort, "mode={mode:?}, request={request}");
        }
    }
}
