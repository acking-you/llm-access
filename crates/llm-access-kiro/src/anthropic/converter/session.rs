//! Conversation/session-id resolution from request metadata, with UUID
//! validation and generated fallbacks.

use uuid::Uuid;

use super::{
    ResolvedConversationId, SessionFallbackReason, SessionIdSource, SessionTracking,
    SESSION_SOURCE_PREVIEW_MAX_CHARS,
};
use crate::anthropic::types::Metadata;

pub fn preview_session_value(value: &str) -> String {
    let mut chars = value.chars();
    let mut preview = chars
        .by_ref()
        .take(SESSION_SOURCE_PREVIEW_MAX_CHARS)
        .collect::<String>();
    if chars.next().is_some() {
        preview.push_str("...[truncated]");
    }
    preview
}

// Extracts a UUID session ID from the Anthropic `user_id` metadata field.
// Supports either a JSON payload containing `session_id` or the legacy
// `..._session_<uuid>...` string format.
#[cfg(test)]
fn extract_session_id(user_id: &str) -> Option<String> {
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(user_id) {
        if let Some(session_id) = value.get("session_id").and_then(|value| value.as_str()) {
            if is_valid_uuid(session_id) {
                return Some(session_id.to_string());
            }
        }
    }

    let pos = user_id.find("session_")?;
    let session_part = &user_id[pos + 8..];
    if session_part.len() < 36 {
        return None;
    }

    let uuid = &session_part[..36];
    is_valid_uuid(uuid).then(|| uuid.to_string())
}

pub fn is_valid_uuid(value: &str) -> bool {
    value.len() == 36 && Uuid::try_parse(value).is_ok()
}

fn generated_fallback(
    reason: SessionFallbackReason,
    source_name: Option<&'static str>,
    source_value_preview: Option<String>,
) -> ResolvedConversationId {
    let conversation_id = Uuid::new_v4().to_string();
    ResolvedConversationId {
        root_conversation_id: conversation_id.clone(),
        conversation_id,
        session_tracking: SessionTracking {
            source: SessionIdSource::GeneratedFallback(reason),
            source_name,
            source_value_preview,
        },
    }
}

pub fn resolve_conversation_id_from_metadata(
    metadata: Option<&Metadata>,
) -> ResolvedConversationId {
    let mut resolved = resolve_metadata_session(metadata);
    resolved.root_conversation_id =
        resolve_root_conversation_id(metadata, &resolved.conversation_id);
    resolved
}

/// The IDE preserves valid persisted roots and self-roots new conversations.
pub fn resolve_root_conversation_id(metadata: Option<&Metadata>, conversation_id: &str) -> String {
    let root = metadata.and_then(|metadata| {
        metadata.root_conversation_id.clone().or_else(|| {
            serde_json::from_str::<serde_json::Value>(metadata.user_id.as_deref()?)
                .ok()?
                .get("root_conversation_id")?
                .as_str()
                .map(str::to_string)
        })
    });
    root.as_deref()
        .filter(|root| is_valid_uuid(root))
        .and_then(|root| Uuid::try_parse(root).ok())
        .map(|root| root.to_string())
        .unwrap_or_else(|| conversation_id.to_string())
}

fn resolve_metadata_session(metadata: Option<&Metadata>) -> ResolvedConversationId {
    let Some(metadata) = metadata else {
        return generated_fallback(SessionFallbackReason::MissingMetadata, None, None);
    };

    if let Some(session_id) = metadata.session_id.as_deref() {
        if is_valid_uuid(session_id) {
            let conversation_id = Uuid::try_parse(session_id)
                .expect("validated UUID")
                .to_string();
            return ResolvedConversationId {
                root_conversation_id: conversation_id.clone(),
                conversation_id,
                session_tracking: SessionTracking {
                    source: SessionIdSource::MetadataJson,
                    source_name: Some("metadata.session_id"),
                    source_value_preview: Some(preview_session_value(session_id)),
                },
            };
        }
        return generated_fallback(
            SessionFallbackReason::InvalidJsonSessionId,
            Some("metadata.session_id"),
            Some(preview_session_value(session_id)),
        );
    }

    let Some(user_id) = metadata.user_id.as_deref() else {
        return generated_fallback(SessionFallbackReason::MissingUserId, None, None);
    };

    let user_id_preview = Some(preview_session_value(user_id));
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(user_id) {
        if let Some(session_id) = value.get("session_id").and_then(|value| value.as_str()) {
            if is_valid_uuid(session_id) {
                return ResolvedConversationId {
                    conversation_id: session_id.to_string(),
                    root_conversation_id: session_id.to_string(),
                    session_tracking: SessionTracking {
                        source: SessionIdSource::MetadataJson,
                        source_name: None,
                        source_value_preview: user_id_preview,
                    },
                };
            }
            return generated_fallback(
                SessionFallbackReason::InvalidJsonSessionId,
                None,
                user_id_preview,
            );
        }
        return generated_fallback(
            SessionFallbackReason::MissingJsonSessionId,
            None,
            user_id_preview,
        );
    }

    let Some(pos) = user_id.find("session_") else {
        return generated_fallback(
            SessionFallbackReason::MissingLegacySessionId,
            None,
            user_id_preview,
        );
    };
    let session_part = &user_id[pos + 8..];
    if session_part.len() < 36 {
        return generated_fallback(
            SessionFallbackReason::InvalidLegacySessionId,
            None,
            user_id_preview,
        );
    }

    let uuid = &session_part[..36];
    if is_valid_uuid(uuid) {
        ResolvedConversationId {
            conversation_id: uuid.to_string(),
            root_conversation_id: uuid.to_string(),
            session_tracking: SessionTracking {
                source: SessionIdSource::MetadataLegacy,
                source_name: None,
                source_value_preview: user_id_preview,
            },
        }
    } else {
        generated_fallback(SessionFallbackReason::InvalidLegacySessionId, None, user_id_preview)
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_session_id_handles_valid_and_invalid_values() {
        assert_eq!(
            extract_session_id("user_x_account__session_8bb5523b-ec7c-4540-a9ca-beb6d79f1552"),
            Some("8bb5523b-ec7c-4540-a9ca-beb6d79f1552".to_string())
        );
        assert_eq!(
            extract_session_id(
                r#"{"device_id":"dev","account_uuid":"acct","session_id":"a0662283-7fd3-4399-a7eb-52b9a717ae88"}"#
            ),
            Some("a0662283-7fd3-4399-a7eb-52b9a717ae88".to_string())
        );
        assert_eq!(extract_session_id(r#"{"session_id":"invalid-uuid"}"#), None);
        assert_eq!(extract_session_id("user_without_session"), None);
        assert_eq!(extract_session_id("user_x__session_invalid-uuid"), None);
    }

    #[test]
    fn uuid_validation_rejects_uuid_shaped_invalid_values() {
        assert!(!is_valid_uuid("00000000-0000-0000-0000-00000000000z"));
        assert!(!is_valid_uuid("00000000000000000000000000000000"));
    }

    #[test]
    fn generated_fallback_uses_ide_uuid_v4_and_self_root() {
        let resolved = resolve_conversation_id_from_metadata(None);
        let uuid = Uuid::parse_str(&resolved.conversation_id).expect("valid fallback UUID");

        assert_eq!(uuid.get_version_num(), 4);
        assert_eq!(resolved.root_conversation_id, resolved.conversation_id);
    }
}
