//! Kiro model mapping, session/affinity resolution, and cache context.

use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use axum::http::HeaderMap;
use llm_access_core::store::{KeyReasoningEffort, KeyReasoningMode, ProviderKiroRoute};
use llm_access_kiro::{
    anthropic::{
        converter::{
            decimal_claude_alias, generation_5_model_spec, model_effort_alias,
            normalize_session_id, preview_session_value, resolve_conversation_id_from_metadata,
            resolve_root_conversation_id, ResolvedConversationId, SessionFallbackReason,
            SessionIdSource, SessionTracking,
        },
        types::{MessagesRequest, OutputConfig, Thinking},
        DEFAULT_KIRO_REASONING_EFFORT,
    },
    cache_policy::{default_kiro_cache_policy, validate_kiro_cache_policy, KiroCachePolicy},
    cache_sim::{
        KiroCacheSimulationConfig, KiroCacheSimulationMode, KiroCacheSimulator,
        RuntimePromptProjection,
    },
};

use super::{KiroCacheContext, KIRO_REQUEST_SESSION_ID_HEADERS};

/// Keep the final protocol-specific reasoning fields observable even when
/// request-chain aggregation discards the upstream body. This contains no
/// prompt content.
pub(super) fn record_kiro_reasoning_fields(
    payload: &MessagesRequest,
    plan: &llm_access_kiro::canonical::EffectiveRequest,
    meta: &mut super::ProviderUsageMetadata,
) {
    use llm_access_kiro::canonical::{generate, responses, Protocol};
    let native_fields = generate::model_fields(&plan.controls);
    let wire_fields = match plan.protocol {
        Protocol::Generate => serde_json::json!(native_fields),
        Protocol::Responses => serde_json::json!(responses::model_fields(&plan.controls)),
    };
    super::usage_meta::merge_routing_diagnostics_json(
        meta,
        &serde_json::json!({"kiro_reasoning": {
            "instruction_placement": match (&plan.conversation.instructions, plan.system_field) {
                (None, _) => "none",
                (Some(_), true) => "dedicated",
                (Some(_), false) => "history",
            },
            "wire_fields": wire_fields,
            "thinking_type": payload.thinking.as_ref().map(|thinking| &thinking.thinking_type),
            "policy_effort": payload.output_config.as_ref().and_then(|config| config.effort.as_deref()),
            "native_fields": native_fields,
        }})
        .to_string(),
    );
}

pub fn apply_kiro_model_mapping(
    model_name_map_json: &str,
    payload: &mut MessagesRequest,
) -> anyhow::Result<Option<(String, String)>> {
    let trimmed = model_name_map_json.trim();
    if trimmed.is_empty() || trimmed == "{}" {
        return Ok(None);
    }
    let map = serde_json::from_str::<BTreeMap<String, String>>(trimmed)?;
    let Some(target_model) = map.get(&payload.model).cloned() else {
        return Ok(None);
    };
    if target_model == payload.model {
        return Ok(None);
    }
    let source_model = payload.model.clone();
    payload.model = target_model.clone();
    Ok(Some((source_model, target_model)))
}

pub fn override_kiro_thinking_from_model_name(payload: &mut MessagesRequest) -> Option<String> {
    let model = payload.model.to_lowercase();
    let generation_5 = generation_5_model_spec(&model);
    let alias_effort = model_effort_alias(&model).map(|(_, effort)| effort);
    if !model.contains("thinking") && generation_5.is_none() && alias_effort.is_none() {
        return None;
    }
    let is_high_reasoning_opus = model.contains("opus")
        && (model.contains("4-6")
            || model.contains("4.6")
            || model.contains("4-7")
            || model.contains("4.7")
            || model.contains("4-8")
            || model.contains("4.8")
            || model.contains("5-5")
            || model.contains("5.5"));
    let is_adaptive = is_high_reasoning_opus
        || generation_5.is_some()
        || alias_effort.is_some()
        || decimal_claude_alias(&model).is_some();
    let thinking = payload.thinking.get_or_insert(Thinking {
        thinking_type: String::new(),
        display: None,
        budget_tokens: 20_000,
    });
    thinking.thinking_type =
        if is_adaptive { "adaptive".to_string() } else { "enabled".to_string() };
    let mut implicit_effort = None;
    if is_adaptive {
        let output_config = payload.output_config.get_or_insert(OutputConfig {
            effort: None,
            format: None,
        });
        if let Some(effort) = alias_effort {
            output_config.effort = Some(effort.to_string());
        } else if output_config.effort.is_none() {
            let effort = DEFAULT_KIRO_REASONING_EFFORT.as_str().to_string();
            output_config.effort = Some(effort.clone());
            implicit_effort = Some(effort);
        }
    }
    implicit_effort
}

fn set_adaptive_thinking(payload: &mut MessagesRequest) {
    payload.thinking = Some(Thinking {
        thinking_type: "adaptive".to_string(),
        budget_tokens: 0,
        display: payload
            .thinking
            .as_ref()
            .and_then(|thinking| thinking.display.clone()),
    });
}

/// Translate a caller's fixed budget using the existing Key budget tiers.
/// Key caps are applied to the budget before it reaches this conversion.
pub(super) fn translate_kiro_thinking_budget(
    payload: &mut MessagesRequest,
    supported_efforts: Option<&[String]>,
) {
    let Some(thinking) = payload
        .thinking
        .as_ref()
        .filter(|thinking| thinking.thinking_type == "enabled")
    else {
        return;
    };
    let budget = u64::try_from(thinking.budget_tokens).unwrap_or(0);
    let budget_effort = [
        KeyReasoningEffort::Low,
        KeyReasoningEffort::Medium,
        KeyReasoningEffort::High,
        KeyReasoningEffort::Xhigh,
    ]
    .into_iter()
    .find(|effort| budget <= effort.budget_ceiling())
    .unwrap_or(KeyReasoningEffort::Max);
    let effort = supported_efforts
        .and_then(|levels| {
            levels
                .iter()
                .filter_map(|level| KeyReasoningEffort::parse(level))
                .filter(|level| *level <= budget_effort)
                .max()
        })
        .unwrap_or(budget_effort);
    set_adaptive_thinking(payload);
    payload
        .output_config
        .get_or_insert(OutputConfig {
            effort: None,
            format: None,
        })
        .effort
        .get_or_insert_with(|| effort.as_str().into());
}

pub(super) fn selected_kiro_effort<'a>(
    thinking_type: Option<&str>,
    explicit_effort: Option<&'a str>,
    selected_model: &str,
) -> Option<&'a str> {
    if !matches!(thinking_type, None | Some("enabled" | "adaptive")) {
        return None;
    }
    explicit_effort.or_else(|| model_effort_alias(selected_model).map(|(_, effort)| effort))
}

/// An explicit effort or a model alias can select a named level even when
/// an older client sends a fixed budget on the same request.
pub(super) fn apply_kiro_requested_effort(payload: &mut MessagesRequest, requested_model: &str) {
    let thinking_type = payload
        .thinking
        .as_ref()
        .map(|thinking| thinking.thinking_type.as_str());
    let explicit_effort = payload
        .output_config
        .as_ref()
        .and_then(|config| config.effort.as_deref());
    let selected_model = if model_effort_alias(requested_model).is_some() {
        requested_model
    } else {
        &payload.model
    };
    let Some(effort) = selected_kiro_effort(thinking_type, explicit_effort, selected_model) else {
        return;
    };
    if explicit_effort.is_none() {
        payload
            .output_config
            .get_or_insert(OutputConfig {
                effort: None,
                format: None,
            })
            .effort = Some(effort.to_string());
    }
    if thinking_type == Some("enabled") {
        set_adaptive_thinking(payload);
    }
}

/// Apply the Key strategy after interpreting the caller's controls. The
/// returned default may be negotiated against the upstream model's catalog.
pub(super) fn apply_kiro_key_reasoning(
    payload: &mut MessagesRequest,
    mode: KeyReasoningMode,
    effort: KeyReasoningEffort,
) -> Option<String> {
    if mode == KeyReasoningMode::Cap {
        apply_kiro_key_reasoning(
            payload,
            KeyReasoningMode::Default,
            effort.min(DEFAULT_KIRO_REASONING_EFFORT),
        );
        if let Some(selected) = payload
            .output_config
            .as_mut()
            .and_then(|config| config.effort.as_mut())
        {
            let mut value = serde_json::Value::String(selected.clone());
            effort.cap_value(&mut value);
            *selected = value
                .as_str()
                .expect("capping a string retains its type")
                .to_string();
        }
        if let Some(thinking) = payload
            .thinking
            .as_mut()
            .filter(|thinking| thinking.thinking_type == "enabled")
        {
            thinking.budget_tokens = thinking.budget_tokens.min(effort.budget_ceiling() as i32);
        }
        // This is an enforced ceiling, not a negotiable default: a model that
        // cannot honor it must fail validation rather than select a higher level.
        return None;
    }
    let explicit_effort = payload
        .output_config
        .as_ref()
        .is_some_and(|config| config.effort.is_some());
    let can_default = !explicit_effort
        && payload
            .thinking
            .as_ref()
            .is_none_or(|thinking| thinking.thinking_type == "adaptive");
    if mode == KeyReasoningMode::Passthrough || (mode == KeyReasoningMode::Default && !can_default)
    {
        return None;
    }
    set_adaptive_thinking(payload);
    payload
        .output_config
        .get_or_insert(OutputConfig {
            effort: None,
            format: None,
        })
        .effort = Some(effort.as_str().to_string());
    (mode == KeyReasoningMode::Default).then(|| effort.as_str().to_string())
}

/// Client fields take precedence over model aliases, then key defaults, then
/// the model's implicit defaults. Force mode deliberately replaces all three.
pub(super) fn resolve_kiro_request_thinking(
    payload: &mut MessagesRequest,
    requested_model: &str,
    mode: KeyReasoningMode,
    effort: KeyReasoningEffort,
) -> Option<String> {
    if mode == KeyReasoningMode::Cap {
        resolve_kiro_request_thinking(
            payload,
            requested_model,
            KeyReasoningMode::Default,
            effort.min(DEFAULT_KIRO_REASONING_EFFORT),
        );
        return apply_kiro_key_reasoning(payload, mode, effort);
    }
    if mode == KeyReasoningMode::Force {
        return apply_kiro_key_reasoning(payload, mode, effort);
    }
    apply_kiro_requested_effort(payload, requested_model);
    let explicit_effort = payload
        .output_config
        .as_ref()
        .is_some_and(|config| config.effort.is_some());
    let client_thinking = payload.thinking.is_some() || explicit_effort;
    let model = payload.model.to_lowercase();
    let explicit_alias = model.contains("thinking");
    let can_apply_alias = !explicit_effort
        && payload
            .thinking
            .as_ref()
            .is_none_or(|thinking| thinking.thinking_type == "adaptive");
    if can_apply_alias && explicit_alias {
        return override_kiro_thinking_from_model_name(payload);
    }
    let key_effort = apply_kiro_key_reasoning(payload, mode, effort);
    if explicit_effort && payload.thinking.is_none() {
        set_adaptive_thinking(payload);
    }
    if client_thinking || key_effort.is_some() {
        return key_effort;
    }
    override_kiro_thinking_from_model_name(payload)
}

/// Preserve identity hints from common external envelopes. `user` and
/// `prompt_cache_key` deliberately are not conversation IDs: many independent
/// conversations can share them. Unknown request content is not reallocated.
pub fn apply_kiro_session_envelope(payload: &mut MessagesRequest, body: &[u8]) {
    #[derive(serde::Deserialize)]
    struct Envelope {
        session_id: Option<serde_json::Value>,
        conversation_id: Option<serde_json::Value>,
        thread_id: Option<serde_json::Value>,
        conversation: Option<serde_json::Value>,
        root_conversation_id: Option<serde_json::Value>,
        parent_session_id: Option<serde_json::Value>,
    }
    fn identifier(value: Option<serde_json::Value>) -> Option<String> {
        match value? {
            serde_json::Value::String(value) => (!value.is_empty()).then_some(value),
            serde_json::Value::Number(value) => Some(value.to_string()),
            serde_json::Value::Object(mut value) => identifier(value.remove("id")),
            _ => None,
        }
    }
    let Ok(envelope) = serde_json::from_slice::<Envelope>(body) else {
        return;
    };
    let session = identifier(envelope.session_id)
        .or_else(|| identifier(envelope.conversation_id))
        .or_else(|| identifier(envelope.thread_id))
        .or_else(|| identifier(envelope.conversation));
    let root = identifier(envelope.root_conversation_id);
    let parent = identifier(envelope.parent_session_id);
    if session.is_some() || root.is_some() || parent.is_some() {
        let metadata = payload.metadata.get_or_insert_default();
        if [
            metadata.kiro_conversation_id.as_deref(),
            metadata.session_id.as_deref(),
            metadata.conversation_id.as_deref(),
        ]
        .into_iter()
        .flatten()
        .all(str::is_empty)
        {
            metadata.session_id = session;
        }
        if metadata
            .root_conversation_id
            .as_deref()
            .is_none_or(str::is_empty)
        {
            metadata.root_conversation_id = root;
        }
        if metadata
            .parent_session_id
            .as_deref()
            .is_none_or(str::is_empty)
        {
            metadata.parent_session_id = parent;
        }
    }
}

pub fn resolve_kiro_request_session(
    headers: &HeaderMap,
    metadata: Option<&llm_access_kiro::anthropic::types::Metadata>,
) -> ResolvedConversationId {
    let mut first_invalid_header: Option<(&'static str, String)> = None;
    for header_name in KIRO_REQUEST_SESSION_ID_HEADERS {
        let Some(raw_value) = headers
            .get(header_name)
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToString::to_string)
        else {
            continue;
        };
        if let Some(conversation_id) = normalize_session_id(&raw_value) {
            return ResolvedConversationId {
                root_conversation_id: kiro_root_conversation_id(
                    headers,
                    metadata,
                    &conversation_id,
                ),
                conversation_id,
                session_tracking: SessionTracking {
                    source: SessionIdSource::RequestHeader,
                    source_name: Some(header_name),
                    source_value_preview: Some(preview_session_value(&raw_value)),
                },
            };
        }
        if first_invalid_header.is_none() {
            first_invalid_header = Some((header_name, preview_session_value(&raw_value)));
        }
    }

    let mut resolved = resolve_conversation_id_from_metadata(metadata);
    resolved.root_conversation_id =
        kiro_root_conversation_id(headers, metadata, &resolved.conversation_id);
    if matches!(resolved.session_tracking.source, SessionIdSource::GeneratedFallback(_)) {
        if let Some((header_name, preview)) = first_invalid_header {
            resolved.session_tracking = SessionTracking {
                source: SessionIdSource::GeneratedFallback(
                    SessionFallbackReason::InvalidHeaderSessionId,
                ),
                source_name: Some(header_name),
                source_value_preview: Some(preview),
            };
        }
    }
    resolved
}

fn kiro_root_conversation_id(
    headers: &HeaderMap,
    metadata: Option<&llm_access_kiro::anthropic::types::Metadata>,
    conversation_id: &str,
) -> String {
    ["x-kiro-root-conversation-id", "x-root-conversation-id", "x-parent-session-id"]
        .into_iter()
        .find_map(|name| {
            headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .and_then(normalize_session_id)
        })
        .unwrap_or_else(|| resolve_root_conversation_id(metadata, conversation_id))
}
pub fn kiro_affinity_session_id(resolved_session: &ResolvedConversationId) -> Option<&str> {
    let session_id = resolved_session.root_conversation_id.as_str();
    (!session_id.is_empty()).then_some(session_id)
}

/// A per-request routing ID cannot identify a repeat moderation hit. Preserve
/// a real root when the client supplied only that, and exact history anchors.
pub(super) fn kiro_moderation_session_id(session: &ResolvedConversationId) -> Option<&str> {
    if matches!(session.session_tracking.source, SessionIdSource::GeneratedFallback(_)) {
        return kiro_affinity_session_id(session).filter(|root| *root != session.conversation_id);
    }
    Some(&session.conversation_id)
}

pub(super) fn cache_policy_for_route(route: &ProviderKiroRoute) -> anyhow::Result<KiroCachePolicy> {
    let policy = if route.cache_policy_json.trim().is_empty() {
        default_kiro_cache_policy()
    } else {
        serde_json::from_str::<KiroCachePolicy>(&route.cache_policy_json)?
    };
    validate_kiro_cache_policy(&policy)?;
    Ok(policy)
}

pub fn build_kiro_cache_context(
    route: &ProviderKiroRoute,
    conversation_state: &llm_access_kiro::wire::ConversationState,
    cache_simulator: &KiroCacheSimulator,
    system_prompt: Option<&str>,
) -> anyhow::Result<KiroCacheContext> {
    let policy = cache_policy_for_route(route)?;
    let simulation_config = KiroCacheSimulationConfig {
        mode: KiroCacheSimulationMode::from_runtime_value(&route.prefix_cache_mode),
        prefix_cache_max_tokens: route.prefix_cache_max_tokens,
        prefix_cache_entry_ttl: Duration::from_secs(route.prefix_cache_entry_ttl_seconds),
        conversation_anchor_max_entries: route.conversation_anchor_max_entries as usize,
        conversation_anchor_ttl: Duration::from_secs(route.conversation_anchor_ttl_seconds),
    };
    let projection = RuntimePromptProjection::from_request(conversation_state, system_prompt)
        .with_cache_scope(
            &route.routing_identity,
            &conversation_state
                .current_message
                .user_input_message
                .model_id,
        );
    let prefix_cache_match = if route.cache_estimation_enabled
        && simulation_config.mode == KiroCacheSimulationMode::PrefixTree
    {
        cache_simulator.match_prefix_from_runtime_projection(
            &projection,
            simulation_config,
            Instant::now(),
        )
    } else {
        llm_access_kiro::cache_sim::PrefixCacheMatch::default()
    };
    Ok(KiroCacheContext {
        credit_floor_burst: None,
        policy,
        simulation_config,
        projection,
        prefix_cache_match,
        conversation_id: conversation_state.conversation_id.clone(),
        cache_kmodels: parse_kiro_cache_kmodels_json(&route.cache_kmodels_json)?,
        billable_model_multipliers: parse_kiro_billable_model_multipliers_json(
            &route.billable_model_multipliers_json,
        )?,
        system_prompt_token_offset: llm_access_core::store::KiroSystemPromptTokenOffset::default(),
    })
}
fn parse_kiro_cache_kmodels_json(value: &str) -> anyhow::Result<BTreeMap<String, f64>> {
    let map = serde_json::from_str::<BTreeMap<String, f64>>(value)?;
    for (model, kmodel) in &map {
        if !kmodel.is_finite() || *kmodel <= 0.0 {
            anyhow::bail!("kiro cache kmodel `{model}` must be positive and finite");
        }
    }
    Ok(map)
}
pub fn parse_kiro_billable_model_multipliers_json(
    value: &str,
) -> anyhow::Result<BTreeMap<String, f64>> {
    llm_access_core::store::parse_kiro_billable_model_multipliers_with_defaults(value)
}
#[cfg(test)]
mod billable_multiplier_tests {
    use super::parse_kiro_billable_model_multipliers_json;

    #[test]
    fn legacy_route_json_without_fable_backfills_default() {
        let multipliers =
            parse_kiro_billable_model_multipliers_json(r#"{"haiku":1.0,"opus":1.5,"sonnet":1.0}"#)
                .expect("legacy three-family route json should parse");

        assert_eq!(multipliers.get("fable"), Some(&2.0));
        assert_eq!(multipliers.get("opus"), Some(&1.5));
    }

    #[test]
    fn route_json_accepts_explicit_fable_multiplier() {
        let multipliers = parse_kiro_billable_model_multipliers_json(r#"{"fable":3.0}"#)
            .expect("fable route json should parse");

        assert_eq!(multipliers.get("fable"), Some(&3.0));
    }
}

#[cfg(test)]
mod thinking_override_tests {
    use llm_access_core::store::{KeyReasoningEffort, KeyReasoningMode};
    use llm_access_kiro::anthropic::types::MessagesRequest;
    use serde_json::json;

    use super::{
        apply_kiro_key_reasoning, override_kiro_thinking_from_model_name,
        resolve_kiro_request_thinking as resolve_with_requested_model,
    };

    fn request(fields: serde_json::Value) -> MessagesRequest {
        let mut body = json!({
            "model": "claude-opus-5", "max_tokens": 32768,
            "messages": [{"role": "user", "content": "hello"}]
        });
        body.as_object_mut()
            .expect("test fixture")
            .extend(fields.as_object().expect("test fixture").clone());
        serde_json::from_value(body).expect("request")
    }

    fn resolve_kiro_request_thinking(
        payload: &mut MessagesRequest,
        mode: KeyReasoningMode,
        effort: KeyReasoningEffort,
    ) -> Option<String> {
        let model = payload.model.clone();
        resolve_with_requested_model(payload, &model, mode, effort)
    }

    #[test]
    fn legacy_budget_yields_to_the_callers_selected_effort() {
        let fields = json!({
            "model": "claude-opus-5.5",
            "thinking": {"type": "enabled", "budget_tokens": 8192, "display": "omitted"},
        });
        let mut alias = request(fields.clone());
        resolve_with_requested_model(
            &mut alias,
            "claude-opus-5-5-max",
            KeyReasoningMode::Default,
            KeyReasoningEffort::High,
        );
        assert_eq!(
            serde_json::to_value(&alias).expect("request JSON")["thinking"],
            json!({"type": "adaptive", "display": "omitted"})
        );
        assert_eq!(
            alias
                .output_config
                .expect("output config")
                .effort
                .as_deref(),
            Some("max")
        );

        let mut explicit = request(fields);
        explicit.output_config = Some(llm_access_kiro::anthropic::types::OutputConfig {
            effort: Some("low".into()),
            format: None,
        });
        resolve_with_requested_model(
            &mut explicit,
            "claude-opus-5-5-max",
            KeyReasoningMode::Cap,
            KeyReasoningEffort::Medium,
        );
        assert_eq!(explicit.thinking.expect("thinking").thinking_type, "adaptive");
        assert_eq!(
            explicit
                .output_config
                .expect("output config")
                .effort
                .as_deref(),
            Some("low")
        );
    }

    #[test]
    fn latest_model_alias_levels_are_capped_after_client_precedence() {
        let efforts = [
            KeyReasoningEffort::Low,
            KeyReasoningEffort::Medium,
            KeyReasoningEffort::High,
            KeyReasoningEffort::Xhigh,
            KeyReasoningEffort::Max,
        ];
        for base in [
            "claude-opus-5.5",
            "claude-opus-5-5",
            "claude-opus-5-6",
            "claude-sonnet-5.6",
            "Opus5.6",
            "claude-sonnet-4.7",
            "claude-opus-5",
            "claude-sonnet-5",
        ] {
            for requested in efforts {
                for suffix in
                    [requested.as_str().to_string(), format!("thinking-{}", requested.as_str())]
                {
                    for ceiling in efforts {
                        let model = format!("{base}-{suffix}");
                        let mut req = request(json!({"model":model}));
                        resolve_kiro_request_thinking(&mut req, KeyReasoningMode::Cap, ceiling);
                        assert_eq!(
                            req.thinking.as_ref().expect("thinking").thinking_type,
                            "adaptive"
                        );
                        assert_eq!(
                            req.output_config
                                .as_ref()
                                .expect("effort")
                                .effort
                                .as_deref(),
                            Some(requested.min(ceiling).as_str()),
                            "{model} cap={ceiling:?}"
                        );
                        // A lower explicit client setting wins over the alias.
                        let mut req =
                            request(json!({"model":model,"output_config":{"effort":"low"}}));
                        resolve_kiro_request_thinking(&mut req, KeyReasoningMode::Cap, ceiling);
                        assert_eq!(
                            req.output_config.expect("effort").effort.as_deref(),
                            Some("low")
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn decimal_claude_thinking_alias_uses_adaptive_mode() {
        for model in [
            "claude-opus-5.5-thinking",
            "claude-opus-5-5-thinking",
            "Opus5.6-thinking",
            "claude-sonnet-5-6-thinking",
        ] {
            let mut req = request(json!({"model":model}));
            resolve_kiro_request_thinking(
                &mut req,
                KeyReasoningMode::Passthrough,
                KeyReasoningEffort::Medium,
            );
            assert_eq!(req.thinking.expect("thinking").thinking_type, "adaptive");
            assert_eq!(req.output_config.expect("output config").effort.as_deref(), Some("high"));
        }
    }

    #[test]
    fn ceiling_limits_aliases_without_raising_lower_client_settings() {
        for (fields, expected_effort, expected_type, expected_budget) in [
            (json!({"model":"claude-opus-5-max"}), Some("medium"), "adaptive", 0),
            (json!({"model":"claude-opus-5-low"}), Some("low"), "adaptive", 0),
            (json!({"output_config":{"effort":"ultra"}}), Some("medium"), "adaptive", 0),
            (json!({"output_config":{"effort":"auto"}}), Some("medium"), "adaptive", 0),
            (
                json!({"model":"claude-opus-5-max","output_config":{"effort":"low"}}),
                Some("low"),
                "adaptive",
                0,
            ),
            (json!({"thinking":{"type":"disabled"}}), None, "disabled", 0),
            (json!({"thinking":{"type":"enabled","budget_tokens":1024}}), None, "enabled", 1024),
            (json!({"thinking":{"type":"enabled","budget_tokens":32000}}), None, "enabled", 8192),
        ] {
            let mut req = request(fields);
            assert_eq!(
                resolve_kiro_request_thinking(
                    &mut req,
                    KeyReasoningMode::Cap,
                    KeyReasoningEffort::Medium
                ),
                None
            );
            assert_eq!(
                req.output_config
                    .as_ref()
                    .and_then(|config| config.effort.as_deref()),
                expected_effort
            );
            let thinking = req.thinking.as_ref().expect("valid test fixture");
            assert_eq!(thinking.thinking_type, expected_type);
            if expected_type == "enabled" {
                assert_eq!(thinking.budget_tokens, expected_budget);
            }
        }
    }

    #[test]
    fn optional_policy_preserves_explicit_levels_budgets_and_disabled_thinking() {
        for mode in [KeyReasoningMode::Default, KeyReasoningMode::Passthrough] {
            for fields in [
                json!({"thinking":{"type":"disabled"}}),
                json!({"thinking":{"type":"enabled","budget_tokens":8192}}),
                json!({"thinking":{"type":"adaptive","display":"summarized"},"output_config":{"effort":"max"}}),
                json!({"model":"claude-opus-5-max","thinking":{"type":"disabled"}}),
                json!({"model":"claude-opus-5-max","thinking":{"type":"adaptive"},"output_config":{"effort":"low"}}),
            ] {
                let mut req = request(fields);
                let original = serde_json::to_value(&req).expect("test fixture");
                assert_eq!(
                    resolve_kiro_request_thinking(&mut req, mode, KeyReasoningEffort::Medium),
                    None
                );
                assert_eq!(serde_json::to_value(&req).expect("test fixture"), original);
                // Direct Anthropic uses the same key policy, without native alias processing.
                assert_eq!(
                    apply_kiro_key_reasoning(&mut req, mode, KeyReasoningEffort::Medium),
                    None
                );
                assert_eq!(serde_json::to_value(&req).expect("test fixture"), original);
            }
        }
    }

    #[test]
    fn default_effort_fills_absent_effort_and_preserves_other_output_settings() {
        for fields in [
            json!({}),
            json!({"thinking":{"type":"adaptive","display":"omitted"}}),
            json!({"output_config":{"format":{"type":"json_schema","schema":{"type":"object"}}}}),
        ] {
            let mut req = request(fields);
            let original_format = req
                .output_config
                .as_ref()
                .and_then(|config| config.format.clone());
            assert_eq!(
                resolve_kiro_request_thinking(
                    &mut req,
                    KeyReasoningMode::Default,
                    KeyReasoningEffort::High
                )
                .as_deref(),
                Some("high")
            );
            assert_eq!(req.thinking.as_ref().expect("test fixture").thinking_type, "adaptive");
            assert_eq!(
                req.output_config
                    .as_ref()
                    .expect("test fixture")
                    .effort
                    .as_deref(),
                Some("high")
            );
            assert_eq!(
                serde_json::to_value(&req.output_config.as_ref().expect("test fixture").format)
                    .expect("format JSON"),
                serde_json::to_value(original_format).expect("format JSON")
            );
        }
    }

    #[test]
    fn passthrough_adds_no_key_effort_and_default_respects_model_aliases() {
        let mut req = request(json!({"model":"claude-sonnet-4-6"}));
        assert_eq!(
            resolve_kiro_request_thinking(
                &mut req,
                KeyReasoningMode::Passthrough,
                KeyReasoningEffort::Medium
            ),
            None
        );
        assert!(req.thinking.is_none());
        assert!(req.output_config.is_none());
        let mut req = request(json!({"model":"claude-opus-5-max"}));
        resolve_kiro_request_thinking(
            &mut req,
            KeyReasoningMode::Default,
            KeyReasoningEffort::Medium,
        );
        assert_eq!(req.output_config.expect("test fixture").effort.as_deref(), Some("max"));
        for mode in [KeyReasoningMode::Default, KeyReasoningMode::Passthrough] {
            let mut req = request(json!({"output_config":{"effort":"high"}}));
            assert_eq!(
                resolve_kiro_request_thinking(&mut req, mode, KeyReasoningEffort::Medium),
                None
            );
            assert_eq!(req.thinking.expect("test fixture").thinking_type, "adaptive");
            assert_eq!(req.output_config.expect("test fixture").effort.as_deref(), Some("high"));
        }
    }

    #[test]
    fn force_replaces_client_thinking_but_preserves_display_and_output_format() {
        for kind in ["disabled", "enabled", "adaptive"] {
            let mut req = request(json!({
                "thinking":{"type":kind,"budget_tokens":8192,"display":"summarized"},
                "output_config":{"effort":"max","format":{"type":"json_schema","schema":{"type":"object"}}}
            }));
            let format = req
                .output_config
                .as_ref()
                .expect("test fixture")
                .format
                .clone();
            assert_eq!(
                resolve_kiro_request_thinking(
                    &mut req,
                    KeyReasoningMode::Force,
                    KeyReasoningEffort::Low
                ),
                None
            );
            let thinking = req.thinking.expect("test fixture");
            assert_eq!(thinking.thinking_type, "adaptive");
            assert_eq!(thinking.budget_tokens, 0);
            assert_eq!(thinking.display.as_deref(), Some("summarized"));
            let output = req.output_config.expect("test fixture");
            assert_eq!(output.effort.as_deref(), Some("low"));
            assert_eq!(
                serde_json::to_value(output.format).expect("format JSON"),
                serde_json::to_value(format).expect("format JSON")
            );
        }
    }

    #[test]
    fn generation_five_override_preserves_explicit_thinking_display_and_budget() {
        for display in ["summarized", "omitted"] {
            let mut request: MessagesRequest = serde_json::from_value(json!({
                "model": "claude-opus-5-max",
                "max_tokens": 1024,
                "messages": [{"role": "user", "content": "hello"}],
                "thinking": {
                    "type": "adaptive",
                    "display": display,
                    "budget_tokens": 12345
                }
            }))
            .expect("request should deserialize");

            override_kiro_thinking_from_model_name(&mut request);

            let thinking = request.thinking.expect("thinking should remain enabled");
            assert_eq!(thinking.thinking_type, "adaptive");
            assert_eq!(thinking.display.as_deref(), Some(display));
            assert_eq!(thinking.budget_tokens, 12_345);
            assert_eq!(
                request
                    .output_config
                    .as_ref()
                    .and_then(|config| config.effort.as_deref()),
                Some("max")
            );
        }
    }
}
