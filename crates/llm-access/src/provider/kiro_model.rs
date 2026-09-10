//! Kiro model mapping, session/affinity resolution, and cache context.

use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use axum::http::HeaderMap;
use llm_access_core::store::ProviderKiroRoute;
use llm_access_kiro::{
    anthropic::{
        converter::{
            generation_5_model_spec, preview_session_value, resolve_conversation_id_from_metadata,
            resolve_root_conversation_id, ResolvedConversationId, SessionFallbackReason,
            SessionIdSource, SessionTracking,
        },
        types::{MessagesRequest, OutputConfig, Thinking},
    },
    cache_policy::{default_kiro_cache_policy, validate_kiro_cache_policy, KiroCachePolicy},
    cache_sim::{
        KiroCacheSimulationConfig, KiroCacheSimulationMode, KiroCacheSimulator,
        RuntimePromptProjection,
    },
    parser::decoder::EventStreamDecoder,
    wire::Event,
};

use super::{
    kiro_session_affinity::KiroSessionAffinity, KiroCacheContext, KIRO_REQUEST_SESSION_ID_HEADERS,
};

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
    if !model.contains("thinking") && generation_5.is_none() {
        return None;
    }
    let is_high_reasoning_opus = model.contains("opus")
        && (model.contains("4-6")
            || model.contains("4.6")
            || model.contains("4-7")
            || model.contains("4.7")
            || model.contains("4-8")
            || model.contains("4.8"));
    let is_adaptive = is_high_reasoning_opus || generation_5.is_some();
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
        if let Some(effort) = generation_5.and_then(|spec| spec.effort()) {
            output_config.effort = Some(effort.to_string());
        } else if output_config.effort.is_none() {
            let effort = generation_5
                .map(|spec| spec.default_effort())
                .unwrap_or("xhigh")
                .to_string();
            output_config.effort = Some(effort.clone());
            implicit_effort = Some(effort);
        }
    }
    implicit_effort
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
        if uuid::Uuid::try_parse(&raw_value).is_ok() {
            let conversation_id = uuid::Uuid::try_parse(&raw_value)
                .expect("validated UUID")
                .to_string();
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
    headers
        .get("x-kiro-root-conversation-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| uuid::Uuid::try_parse(value.trim()).ok())
        .map(|root| root.to_string())
        .unwrap_or_else(|| resolve_root_conversation_id(metadata, conversation_id))
}
pub fn kiro_affinity_session_id(resolved_session: &ResolvedConversationId) -> Option<&str> {
    if matches!(resolved_session.session_tracking.source, SessionIdSource::GeneratedFallback(_)) {
        return None;
    }
    let session_id = resolved_session.conversation_id.trim();
    (!session_id.is_empty()).then_some(session_id)
}
pub fn remember_kiro_session_affinity(
    affinity: &KiroSessionAffinity,
    key_id: &str,
    session_id: Option<&str>,
    account_name: &str,
) {
    let Some(session_id) = session_id else {
        return;
    };
    affinity.remember(key_id, session_id, account_name);
}
pub fn build_kiro_cache_context(
    route: &ProviderKiroRoute,
    conversation_state: &llm_access_kiro::wire::ConversationState,
    cache_simulator: &KiroCacheSimulator,
) -> anyhow::Result<KiroCacheContext> {
    let policy = if route.cache_policy_json.trim().is_empty() {
        default_kiro_cache_policy()
    } else {
        serde_json::from_str::<KiroCachePolicy>(&route.cache_policy_json)?
    };
    validate_kiro_cache_policy(&policy)?;
    let simulation_config = KiroCacheSimulationConfig {
        mode: KiroCacheSimulationMode::from_runtime_value(&route.prefix_cache_mode),
        prefix_cache_max_tokens: route.prefix_cache_max_tokens,
        prefix_cache_entry_ttl: Duration::from_secs(route.prefix_cache_entry_ttl_seconds),
        conversation_anchor_max_entries: route.conversation_anchor_max_entries as usize,
        conversation_anchor_ttl: Duration::from_secs(route.conversation_anchor_ttl_seconds),
    };
    let projection = RuntimePromptProjection::from_conversation_state(conversation_state);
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
pub(crate) fn decode_kiro_events_from_bytes(bytes: &[u8]) -> Result<Vec<Event>, String> {
    let mut decoder = EventStreamDecoder::new();
    let _ = decoder.feed(bytes);
    let mut events = Vec::new();
    for result in decoder.decode_iter() {
        let frame = result.map_err(|err| format!("failed to decode kiro event frame: {err}"))?;
        let event =
            Event::from_frame(frame).map_err(|err| format!("failed to parse kiro event: {err}"))?;
        events.push(event);
    }
    Ok(events)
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
    use llm_access_kiro::anthropic::types::MessagesRequest;
    use serde_json::json;

    use super::override_kiro_thinking_from_model_name;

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
