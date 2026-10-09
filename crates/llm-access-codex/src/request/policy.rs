//! Codex model-routing and billing policy: spark remap, fast tier, store
//! alignment, billable multiplier.


use axum::body::Bytes;
use llm_access_core::store::CodexFastMode;
use serde_json::Value;

use super::{
    native_responses::normalize_input_replay_items,
    normalization::{is_azure_responses_upstream_base, validate_responses_prompt_source},
};
use crate::{
    error::{internal_error, CodexGatewayResult},
    types::PreparedGatewayRequest,
    FAST_BILLABLE_MULTIPLIER, GPT53_CODEX_MODEL_ID, GPT53_CODEX_SPARK_MODEL_ID,
    ULTRAFAST_BILLABLE_MULTIPLIER,
};

/// Remove request fields that the Spark transport explicitly rejects.
pub(super) fn normalize_gpt53_codex_spark_request(root: &mut serde_json::Map<String, Value>) {
    if root.get("model").and_then(Value::as_str) != Some(GPT53_CODEX_SPARK_MODEL_ID) {
        return;
    }
    if let Some(reasoning) = root.get_mut("reasoning").and_then(Value::as_object_mut) {
        reasoning.remove("summary");
    }
    root.remove("stream_options");
}

/// Map the public `gpt-5.3-codex` id onto the current upstream Spark id.
pub fn apply_gpt53_codex_spark_mapping(
    prepared: &PreparedGatewayRequest,
    enabled: bool,
) -> CodexGatewayResult<PreparedGatewayRequest> {
    if !enabled || prepared.model.as_deref() != Some(GPT53_CODEX_MODEL_ID) {
        return Ok(prepared.clone());
    }

    let mut value = serde_json::from_slice::<Value>(&prepared.request_body)
        .map_err(|err| internal_error("Failed to parse mapped llm gateway request body", err))?;
    let Some(root) = value.as_object_mut() else {
        return Err(internal_error(
            "Failed to map llm gateway request model",
            "request body is not a JSON object",
        ));
    };
    root.insert("model".to_string(), Value::String(GPT53_CODEX_SPARK_MODEL_ID.to_string()));
    normalize_gpt53_codex_spark_request(root);
    let request_body =
        Bytes::from(serde_json::to_vec(&value).map_err(|err| {
            internal_error("Failed to encode mapped llm gateway request body", err)
        })?);

    let mut mapped = prepared.clone();
    mapped.request_body = request_body;
    mapped.model = Some(GPT53_CODEX_SPARK_MODEL_ID.to_string());
    mapped.client_visible_model = Some(GPT53_CODEX_MODEL_ID.to_string());
    Ok(mapped)
}
/// What the fast policy did to one request's service tier.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CodexFastPolicyOutcome {
    /// Tier the client asked for, before normalization.
    pub requested: Option<String>,
    /// Tier sent upstream, or `None` when the policy removed it.
    pub effective: Option<String>,
    /// Whether a requested fast/priority/ultrafast tier was removed because the
    /// policy disallowed it. Normalizing `fast` to `priority` is not a
    /// removal.
    pub stripped: bool,
}

/// Apply the per-key Codex fast policy to the upstream request body.
///
/// `ForceOff` and `Passthrough` leave an explicit `flex` tier untouched,
/// matching Codex, which treats Flex as a plain API request option rather than
/// a fast-tier hint. `ForceOn` deliberately overrides it: that mode is an
/// operator decision to use at least priority. Explicit ultrafast stays
/// ultrafast.
pub fn apply_codex_fast_policy(
    prepared: &PreparedGatewayRequest,
    mode: CodexFastMode,
) -> CodexGatewayResult<PreparedGatewayRequest> {
    apply_codex_fast_policy_with_outcome(prepared, mode).map(|(prepared, _)| prepared)
}

/// Apply the fast policy and report the tier actually sent upstream.
pub fn apply_codex_fast_policy_with_outcome(
    prepared: &PreparedGatewayRequest,
    mode: CodexFastMode,
) -> CodexGatewayResult<(PreparedGatewayRequest, CodexFastPolicyOutcome)> {
    let mut root = super::raw_object::RawObject::parse(&prepared.request_body)
        .map_err(|err| internal_error("Failed to parse llm gateway request body", err))?;
    let mut service_tier = root
        .value("service_tier")
        .map_err(|err| internal_error("Failed to decode service tier", err))?;
    let mut outcome = CodexFastPolicyOutcome {
        requested: service_tier
            .as_ref()
            .and_then(Value::as_str)
            .map(str::to_string),
        ..CodexFastPolicyOutcome::default()
    };
    let mut changed = false;
    if let Some(tier) = service_tier.as_mut() {
        let normalized_fast = tier
            .as_str()
            .is_some_and(|raw| raw.eq_ignore_ascii_case("fast"));
        let is_priority = tier
            .as_str()
            .is_some_and(|raw| raw.eq_ignore_ascii_case("priority"));
        let is_ultrafast = tier
            .as_str()
            .is_some_and(|raw| raw.eq_ignore_ascii_case("ultrafast"));
        if normalized_fast {
            *tier = Value::String("priority".to_string());
            changed = true;
        }
        if matches!(mode, CodexFastMode::ForceOff)
            && (normalized_fast || is_priority || is_ultrafast)
        {
            root.remove("service_tier");
            service_tier = None;
            changed = true;
            outcome.stripped = true;
        }
    }
    if matches!(mode, CodexFastMode::ForceOn)
        && !service_tier.as_ref().is_some_and(|tier| {
            tier.as_str().is_some_and(|raw| {
                raw.eq_ignore_ascii_case("priority") || raw.eq_ignore_ascii_case("ultrafast")
            })
        })
    {
        let tier = Value::String("priority".to_string());
        root.set("service_tier", &tier)
            .map_err(|err| internal_error("Failed to encode forced Codex service tier", err))?;
        service_tier = Some(tier);
        changed = true;
    }
    outcome.effective = service_tier
        .as_ref()
        .and_then(Value::as_str)
        .map(str::to_string);

    let billable_multiplier =
        service_tier_multiplier(service_tier.as_ref().and_then(Value::as_str));
    if !changed && prepared.billable_multiplier == billable_multiplier {
        return Ok((prepared.clone(), outcome));
    }

    if let Some(tier) = service_tier {
        root.set("service_tier", &tier)
            .map_err(|err| internal_error("Failed to encode service tier", err))?;
    }
    let request_body = Bytes::from(root.encode().map_err(|err| {
        internal_error("Failed to encode llm gateway fast-policy request body", err)
    })?);

    let mut adjusted = prepared.clone();
    adjusted.request_body = request_body;
    adjusted.billable_multiplier = billable_multiplier;
    Ok((adjusted, outcome))
}
/// Align the outgoing native responses `store` field with the selected
/// upstream provider semantics.
pub fn align_responses_store_with_upstream(
    prepared: &PreparedGatewayRequest,
    upstream_base: &str,
) -> CodexGatewayResult<PreparedGatewayRequest> {
    if !prepared.upstream_path.starts_with("/v1/responses")
        && !super::is_responses_inference_path(&prepared.upstream_path)
    {
        return Ok(prepared.clone());
    }

    let mut value = serde_json::from_slice::<Value>(&prepared.request_body).map_err(|err| {
        internal_error("Failed to parse llm gateway request body for store alignment", err)
    })?;
    let Some(root) = value.as_object_mut() else {
        return Err(internal_error(
            "Failed to align llm gateway request store field",
            "request body is not a JSON object",
        ));
    };

    let changed = if prepared.upstream_path.starts_with("/v1/responses/compact") {
        let removed_store = root.remove("store").is_some();
        let removed_previous_response_id = root.remove("previous_response_id").is_some();
        let normalized_input = normalize_input_replay_items(root);
        removed_store || removed_previous_response_id || normalized_input
    } else {
        let is_azure = is_azure_responses_upstream_base(upstream_base);
        let store = is_azure;
        let mut changed = false;
        if root.get("store") != Some(&Value::Bool(store)) {
            root.insert("store".to_string(), Value::Bool(store));
            changed = true;
        }
        if !store && root.remove("previous_response_id").is_some() {
            changed = true;
        }
        if !(store && is_azure) && normalize_input_replay_items(root) {
            changed = true;
        }
        validate_responses_prompt_source("/v1/responses", root)?;
        changed
    };

    if !changed {
        return Ok(prepared.clone());
    }

    let request_body = Bytes::from(serde_json::to_vec(&value).map_err(|err| {
        internal_error("Failed to encode llm gateway request body after store alignment", err)
    })?);

    let mut aligned = prepared.clone();
    aligned.request_body = request_body;
    Ok(aligned)
}
/// Convert request-level service tier hints into a billing multiplier.
/// Resolve the billing multiplier implied by a request JSON object.
pub fn resolve_billable_multiplier(json_value: Option<&Value>) -> u64 {
    service_tier_multiplier(
        json_value
            .and_then(|value| value.get("service_tier"))
            .and_then(Value::as_str),
    )
}

fn service_tier_multiplier(tier: Option<&str>) -> u64 {
    match tier {
        Some(tier) if tier.eq_ignore_ascii_case("ultrafast") => ULTRAFAST_BILLABLE_MULTIPLIER,
        Some(tier)
            if tier.eq_ignore_ascii_case("priority") || tier.eq_ignore_ascii_case("fast") =>
        {
            FAST_BILLABLE_MULTIPLIER
        },
        _ => 1,
    }
}
