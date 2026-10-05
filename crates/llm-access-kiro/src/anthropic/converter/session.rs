//! IDE conversation identity: preserve opaque IDs up to 128 characters,
//! deterministically encode other external IDs, and self-root new sessions.

use sha2::{Digest, Sha256};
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

/// The IDE accepts nonempty strings of at most 128 characters, including
/// `sess_<uuid>`. Do not require UUIDs or change already valid opaque IDs.
/// External identifiers outside that envelope get a deterministic, wire-safe
/// representation; a malformed identifier must not create a new session per
/// turn.
pub fn normalize_session_id(value: &str) -> Option<String> {
    if value.is_empty() {
        return None;
    }
    if value.encode_utf16().count() <= 128 && !value.chars().any(char::is_control) {
        Some(value.to_owned())
    } else {
        Some(format!("sess_{:x}", Sha256::digest(value.as_bytes())))
    }
}

fn generated_fallback(
    reason: SessionFallbackReason,
    source_name: Option<&'static str>,
    source_value_preview: Option<String>,
) -> ResolvedConversationId {
    let conversation_id = format!("sess_{}", Uuid::new_v4());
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

/// A fork retains its root. A parent ID is only used when no explicit root
/// exists; the gateway can resolve that parent to an already known root.
pub fn resolve_root_conversation_id(metadata: Option<&Metadata>, conversation_id: &str) -> String {
    let Some(metadata) = metadata else {
        return conversation_id.to_owned();
    };
    for root in [
        metadata.kiro_root_conversation_id.as_deref(),
        metadata.root_conversation_id.as_deref(),
        metadata.parent_session_id.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        if let Some(root) = normalize_session_id(root) {
            return root;
        }
    }
    if let Some(value) = metadata
        .user_id
        .as_deref()
        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
    {
        for name in ["kiro:root_conversation_id", "root_conversation_id", "parent_session_id"] {
            if let Some(root) = value
                .get(name)
                .and_then(|value| value.as_str())
                .and_then(normalize_session_id)
            {
                return root;
            }
        }
    }
    conversation_id.to_owned()
}

fn explicit_session(
    value: &str,
    source: SessionIdSource,
    name: &'static str,
) -> Option<ResolvedConversationId> {
    let conversation_id = normalize_session_id(value)?;
    Some(ResolvedConversationId {
        root_conversation_id: conversation_id.clone(),
        conversation_id,
        session_tracking: SessionTracking {
            source,
            source_name: Some(name),
            source_value_preview: Some(preview_session_value(value)),
        },
    })
}

fn resolve_metadata_session(metadata: Option<&Metadata>) -> ResolvedConversationId {
    let Some(metadata) = metadata else {
        return generated_fallback(SessionFallbackReason::MissingMetadata, None, None);
    };
    for (name, value) in [
        ("metadata.kiro:conversation_id", metadata.kiro_conversation_id.as_deref()),
        ("metadata.session_id", metadata.session_id.as_deref()),
        ("metadata.conversation_id", metadata.conversation_id.as_deref()),
    ] {
        if let Some(session) =
            value.and_then(|value| explicit_session(value, SessionIdSource::MetadataJson, name))
        {
            return session;
        }
    }
    let Some(user_id) = metadata.user_id.as_deref() else {
        return generated_fallback(SessionFallbackReason::MissingUserId, None, None);
    };
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(user_id) {
        for name in ["kiro:conversation_id", "session_id", "conversation_id"] {
            if let Some(session) =
                value
                    .get(name)
                    .and_then(|value| value.as_str())
                    .and_then(|value| {
                        explicit_session(value, SessionIdSource::MetadataJson, "metadata.user_id")
                    })
            {
                return session;
            }
        }
        return generated_fallback(SessionFallbackReason::MissingJsonSessionId, None, None);
    }
    // Claude Code's legacy identity includes a UUID after `session_`, with
    // optional suffix data. Do not interpret an arbitrary user ID as a session.
    if let Some((_, suffix)) = user_id.rsplit_once("session_") {
        if let Some(uuid) = suffix
            .get(..36)
            .and_then(|value| Uuid::try_parse(value).ok())
        {
            return explicit_session(
                &uuid.to_string(),
                SessionIdSource::MetadataLegacy,
                "metadata.user_id",
            )
            .expect("nonempty UUID");
        }
        if let Some(session) =
            explicit_session(suffix, SessionIdSource::MetadataLegacy, "metadata.user_id")
        {
            return session;
        }
    }
    generated_fallback(SessionFallbackReason::MissingLegacySessionId, None, None)
}

#[cfg(test)]
pub(super) fn is_valid_uuid(value: &str) -> bool {
    Uuid::try_parse(value).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ide_and_external_session_ids_are_stable_and_wire_safe() {
        for input in [
            "sess_11111111-1111-4111-8111-111111111111",
            "ses_opaque-client",
            "对话-1",
            "abc def",
            "00000000-0000-0000-0000-00000000000z",
        ] {
            assert_eq!(normalize_session_id(input).as_deref(), Some(input));
        }
        for input in ["x".repeat(129), "line\nbreak".to_string()] {
            let id = normalize_session_id(&input).expect("nonempty session ID");
            assert!(id.len() <= 128 && !id.chars().any(char::is_control));
            assert_eq!(Some(id), normalize_session_id(&input));
        }
        assert_eq!(normalize_session_id(""), None);
        assert_eq!(normalize_session_id("  ").as_deref(), Some("  "));
        assert_eq!(
            normalize_session_id(&"😀".repeat(64)).as_deref(),
            Some("😀".repeat(64).as_str())
        );
        assert!(normalize_session_id(&"😀".repeat(65))
            .expect("valid session fixture")
            .starts_with("sess_"));
    }

    #[test]
    fn ide_metadata_retains_leaf_and_root_with_explicit_precedence() {
        let metadata: Metadata = serde_json::from_value(serde_json::json!({
            "kiro:conversation_id":"sess_child", "session_id":"other",
            "kiro:root_conversation_id":"sess_root", "parent_session_id":"parent"
        }))
        .expect("valid session fixture");
        let result = resolve_conversation_id_from_metadata(Some(&metadata));
        assert_eq!(result.conversation_id, "sess_child");
        assert_eq!(result.root_conversation_id, "sess_root");
    }

    #[test]
    fn legacy_and_json_clients_keep_their_session_identity() {
        for (user_id, expected) in [
            (r#"{"session_id":"ses_opaque"}"#, "ses_opaque"),
            (
                "user_x_account__session_8bb5523b-ec7c-4540-a9ca-beb6d79f1552_suffix",
                "8bb5523b-ec7c-4540-a9ca-beb6d79f1552",
            ),
        ] {
            let metadata = Metadata {
                user_id: Some(user_id.into()),
                ..Default::default()
            };
            assert_eq!(
                resolve_conversation_id_from_metadata(Some(&metadata)).conversation_id,
                expected
            );
        }
    }

    #[test]
    fn missing_session_is_new_and_self_rooted_not_derived_from_user_identity() {
        let metadata = Metadata {
            user_id: Some("same-user".into()),
            ..Default::default()
        };
        let first = resolve_conversation_id_from_metadata(Some(&metadata));
        let second = resolve_conversation_id_from_metadata(Some(&metadata));
        assert_ne!(first.conversation_id, second.conversation_id);
        assert_eq!(first.root_conversation_id, first.conversation_id);
        assert_eq!(
            Uuid::parse_str(
                first
                    .conversation_id
                    .strip_prefix("sess_")
                    .expect("IDE session prefix")
            )
            .expect("valid session fixture")
            .get_version_num(),
            4
        );
    }
}
