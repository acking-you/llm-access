//! Resolve all identities before moderation, then keep them for every retry.
use axum::http::HeaderMap;
use llm_access_kiro::{
    anthropic::{
        converter::{
            convert_normalized_request_with_resolved_session_and_profile, KiroRequestProfile,
            ResolvedConversationId, SessionIdSource,
        },
        types::MessagesRequest,
    },
    cache_sim::RuntimePromptProjection,
};
use serde_json::json;

use super::{scoped_hash, HistoryIdentity, KiroSessionAffinity};
use crate::provider::{
    kiro_model::resolve_kiro_request_session, usage_meta::merge_routing_diagnostics_json,
    ProviderUsageMetadata,
};

pub(crate) async fn resolve(
    affinity: &KiroSessionAffinity,
    key_id: &str,
    headers: &HeaderMap,
    payload: &MessagesRequest,
    profile: Option<&KiroRequestProfile>,
    meta: &mut ProviderUsageMetadata,
) -> ResolvedConversationId {
    let mut resolved = resolve_kiro_request_session(headers, payload.metadata.as_ref());
    let mut persistence_error = None;
    // Exact completed-history anchors only. Never derive a conversation from
    // user ID, a shared system prompt, cache key, or the first user message.
    if let SessionIdSource::GeneratedFallback(reason) = resolved.session_tracking.source.clone() {
        if payload.messages.len() > 1 {
            if let Ok(conversion) =
                llm_access_kiro::anthropic::image_preprocessing::normalize_request_async(payload)
                    .await
                    .and_then(|normalized| {
                        convert_normalized_request_with_resolved_session_and_profile(
                            normalized,
                            false,
                            resolved.clone(),
                            profile,
                        )
                    })
            {
                for top_level in [false, true] {
                    let state = conversion.conversation_state_for_system_prompt_field(top_level);
                    let projection = RuntimePromptProjection::from_conversation_state(&state);
                    match affinity
                        .history(key_id, projection.lookup_anchor_hash())
                        .await
                    {
                        Ok(Some(identity)) => {
                            resolved.conversation_id = identity.conversation_id;
                            resolved.root_conversation_id = identity.root_conversation_id;
                            resolved.session_tracking.source =
                                SessionIdSource::RecoveredAnchor(reason.clone());
                            break;
                        },
                        Ok(None) => {},
                        Err(_) => {
                            persistence_error = Some("history_read_failed");
                            break;
                        },
                    }
                }
            }
        }
    }
    // If only a parent (or a leaf ID on a resumed branch) was supplied, use its
    // known root. Explicit unrelated roots are never merged by content alone.
    match affinity.root(key_id, &resolved.root_conversation_id).await {
        Ok(Some(root)) => resolved.root_conversation_id = root,
        Ok(None) => {},
        Err(_) => persistence_error = Some("lineage_read_failed"),
    }
    let (source, fallback_reason) = match &resolved.session_tracking.source {
        SessionIdSource::RequestHeader => ("request_header", None),
        SessionIdSource::MetadataJson => ("metadata", None),
        SessionIdSource::MetadataLegacy => ("legacy_metadata", None),
        SessionIdSource::RecoveredAnchor(reason) => ("exact_history", Some(reason.as_str())),
        SessionIdSource::GeneratedFallback(reason) => ("generated", Some(reason.as_str())),
    };
    merge_routing_diagnostics_json(
        meta,
        &json!({"kiro_session":{
            "source":source, "source_field":resolved.session_tracking.source_name,
            "fallback_reason":fallback_reason,
            "conversation_hash":scoped_hash(&[key_id, &resolved.conversation_id]),
            "root_hash":scoped_hash(&[key_id, &resolved.root_conversation_id]),
            "is_branch":resolved.root_conversation_id != resolved.conversation_id,
            "persistent":affinity.persistent(), "persistence_error":persistence_error,
            "identity_format":"ide_opaque_128", "diagnostic_ids":"sha256_key_scoped"
        }})
        .to_string(),
    );
    resolved
}

pub(crate) async fn record_completed(
    affinity: &KiroSessionAffinity,
    key_id: &str,
    identity: &HistoryIdentity,
    projection: &RuntimePromptProjection,
    assistant: &llm_access_kiro::wire::AssistantMessage,
    meta: &mut ProviderUsageMetadata,
) {
    let hash = projection.build_resume_anchor_hash(assistant);
    let outcome = affinity.remember_history(key_id, &hash, identity).await;
    let error = outcome.is_err();
    let recoverable = outcome.unwrap_or(false);
    merge_routing_diagnostics_json(
        meta,
        &json!({"kiro_session_history":{
            "recorded":!error, "recoverable":recoverable, "persistent":affinity.persistent(),
            "error":error.then_some("history_write_failed")
        }})
        .to_string(),
    );
}
