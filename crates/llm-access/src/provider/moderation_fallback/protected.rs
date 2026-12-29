//! Insert one protected handoff only after ordinary graph selection. Keeping
//! the selected route pending preserves weighted/round-robin order, managed
//! peers, node retry budgets, and all terminal decisions.
use llm_access_core::store::{
    FallbackNodePolicy, FallbackRoutingStrategy, FallbackServiceProtocol,
};

use super::*;

pub(super) struct Handoff {
    pub target: graph::ResolvedTarget,
    pub approved: liftgate::Approved,
}

// These are explicit failures from the fixed instance. A new start cannot
// release a worker or create a missing parent tool turn. Keep generic
// transport errors and all other providers on their normal retry policy.
const BUSY: &str = "upstream failed the turn (upstream_unavailable): Claude Code is busy. Finish \
                    an active turn before starting another session.";
const NO_TOOL_TURN: &str = "upstream failed the turn (invalid_request): Claude Code tool result \
                            has no matching live turn. Check the instance, conversation, model \
                            and call IDs";

pub(super) fn session_reason(message: &str) -> Option<&'static str> {
    match message.trim() {
        BUSY => Some("instance_busy"),
        NO_TOOL_TURN => Some("tool_turn_missing"),
        _ => None,
    }
}

pub(super) fn session_failure(status: StatusCode, body: &[u8]) -> Option<&'static str> {
    if body.len() > 8192 || !matches!(status, StatusCode::BAD_GATEWAY | StatusCode::BAD_REQUEST) {
        return None;
    }
    let envelope = serde_json::from_slice::<Value>(body).ok()?;
    let message = envelope.pointer("/error/message")?.as_str()?.trim();
    match (status, message) {
        (StatusCode::BAD_GATEWAY, BUSY) | (StatusCode::BAD_REQUEST, NO_TOOL_TURN) => {
            session_reason(message)
        },
        _ => None,
    }
}

pub(super) fn record_failure(meta: &mut ProviderUsageMetadata, reason: &str) {
    merge_routing_diagnostics_json(
        meta,
        &json!({"liftgate_failure":{"reason":reason,"retryable":false}}).to_string(),
    );
}

pub(super) fn is_grok(model: &str) -> bool {
    let name = model
        .rsplit([':', '/'])
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    name == "grok" || name.starts_with("grok-") || name.starts_with("grok.")
}

pub(super) async fn before_grok(input: &mut ModerationFallbackInput) -> Option<Handoff> {
    if input.provider_type != ProviderType::Kiro || !input.review_id.is_empty() {
        return None;
    }
    let protocol = match input.endpoint.as_str() {
        "/v1/messages" | "/cc/v1/messages" => FallbackServiceProtocol::AnthropicMessages,
        "/v1/responses" => FallbackServiceProtocol::Responses,
        _ => return None,
    };
    let route = input.liftgate.take()?;
    let original = input.original_model.as_deref().unwrap_or_default();
    let (approved, report) = route
        .evaluate(&input.key, &input.client_body, original)
        .await?;
    merge_routing_diagnostics_json(&mut input.usage_meta, &json!({"liftgate":report}).to_string());
    let approved = approved?;
    let target = graph::ResolvedTarget {
        target: ModerationFallbackTarget {
            provider_type: liftgate::PROVIDER.into(),
            model: approved.model.clone(),
            base_url: approved.base().to_owned(),
            api_key: String::new(),
        },
        managed_routes: Vec::new(),
        managed_strategy: FallbackRoutingStrategy::Ordered,
        node: Some(graph::NodeContext {
            stage_id: "before-grok".into(),
            node_id: liftgate::PROVIDER.into(),
            name: "Liftgate Claude Code".into(),
            service_id: None,
            requested_model: input.original_model.clone().unwrap_or_default(),
            mapped_family: None,
            priority: 0,
            strategy: FallbackRoutingStrategy::Ordered,
            weight: 1,
            policy: FallbackNodePolicy {
                retries: liftgate::RETRIES,
                retry_statuses: vec![502, 503, 504],
                headers_timeout_seconds: Some(
                    input
                        .key
                        .fallback
                        .first_output_timeout_seconds
                        .unwrap_or(60),
                ),
                ..Default::default()
            },
            protocol: Some(protocol),
            deadline: None,
        }),
    };
    Some(Handoff {
        target,
        approved,
    })
}

#[cfg(test)]
mod tests;
