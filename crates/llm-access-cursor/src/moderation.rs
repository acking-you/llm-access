//! Fail-closed keyword moderation for the Cursor request path.

use std::{collections::HashSet, sync::Arc};

use llm_access_core::{
    moderation::{extract_moderation_text, ModerationMatcher},
    store::{AdminModerationStore, ModerationRuntimeSnapshot},
};
use llm_access_store::postgres::PostgresControlRepository;

use crate::error::CursorGatewayError;

/// In-memory Cursor moderation policy.
#[derive(Clone)]
pub struct CursorModeration {
    inner: Arc<Inner>,
}

enum Inner {
    Unavailable(String),
    Ready(Box<Ready>),
}

struct Ready {
    matcher: Option<ModerationMatcher>,
    banned_sessions: HashSet<String>,
}

impl CursorModeration {
    /// Load the control-plane snapshot. A store error is unavailable
    /// (fail-closed).
    pub async fn load(store: &PostgresControlRepository) -> Self {
        match store.load_moderation_runtime_snapshot().await {
            Ok(snapshot) => match Self::from_snapshot(snapshot) {
                Ok(gate) => gate,
                Err(error) => Self::unavailable(error.to_string()),
            },
            Err(error) => Self::unavailable(error.to_string()),
        }
    }

    /// Compile a snapshot into a gate.
    pub fn from_snapshot(snapshot: ModerationRuntimeSnapshot) -> anyhow::Result<Self> {
        let keywords = snapshot
            .keywords
            .iter()
            .map(|keyword| (keyword.keyword.as_str(), keyword.categories.clone()));
        let allowlist = snapshot
            .allowlist_keywords
            .iter()
            .map(|keyword| keyword.keyword.as_str());
        let matcher = ModerationMatcher::build_with_allowlist(keywords, allowlist)?;
        let banned_sessions = snapshot
            .banned_sessions
            .into_iter()
            .map(|session| session.session_key)
            .collect();
        Ok(Self {
            inner: Arc::new(Inner::Ready(Box::new(Ready {
                matcher,
                banned_sessions,
            }))),
        })
    }

    /// Policy store could not be read.
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self {
            inner: Arc::new(Inner::Unavailable(message.into())),
        }
    }

    /// True when a snapshot was compiled successfully (including an empty
    /// policy).
    pub fn is_ready(&self) -> bool {
        matches!(self.inner.as_ref(), Inner::Ready(_))
    }

    /// Scan one request body. Fail-closed when the snapshot is unavailable.
    pub fn enforce(
        &self,
        body: &[u8],
        session_key: Option<&str>,
    ) -> Result<(), CursorGatewayError> {
        match self.inner.as_ref() {
            Inner::Unavailable(error) => Err(CursorGatewayError::overloaded(format!(
                "Cursor moderation is unavailable: {error}"
            ))),
            Inner::Ready(ready) => ready.enforce(body, session_key),
        }
    }
}

impl Ready {
    fn enforce(&self, body: &[u8], session_key: Option<&str>) -> Result<(), CursorGatewayError> {
        if let Some(session_key) = session_key {
            if self.banned_sessions.contains(session_key) {
                return Err(CursorGatewayError::permission(
                    "Request blocked by moderation: session is banned.",
                ));
            }
        }
        let Some(matcher) = &self.matcher else {
            return Ok(());
        };
        let parsed = serde_json::from_slice::<serde_json::Value>(body).unwrap_or_default();
        let scanned = matcher.normalize(&extract_moderation_text(&parsed));
        if matcher.find(&scanned).is_some() {
            return Err(CursorGatewayError::permission("Request blocked by moderation."));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use llm_access_core::store::{ModerationKeyword, ModerationRuntimeSnapshot};

    use super::CursorModeration;

    fn keyword(phrase: &str) -> ModerationKeyword {
        ModerationKeyword {
            id: 1,
            keyword: phrase.to_string(),
            categories: Vec::new(),
            note: None,
            source: "test".into(),
            created_at_ms: 0,
        }
    }

    #[test]
    fn unavailable_policy_fails_closed() {
        let gate = CursorModeration::unavailable("control db down");
        let error = gate
            .enforce(br#"{"messages":[]}"#, None)
            .expect_err("closed");
        assert_eq!(error.status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
    }

    #[test]
    fn empty_policy_allows() {
        let gate = CursorModeration::from_snapshot(ModerationRuntimeSnapshot::default())
            .expect("empty snapshot");
        gate.enforce(br#"{"messages":[{"role":"user","content":"hello"}]}"#, None)
            .expect("allow");
    }

    #[test]
    fn keyword_hit_blocks() {
        let gate = CursorModeration::from_snapshot(ModerationRuntimeSnapshot {
            keywords: vec![keyword("build a bomb")],
            ..ModerationRuntimeSnapshot::default()
        })
        .expect("snapshot");
        let error = gate
            .enforce(br#"{"messages":[{"role":"user","content":"please BUILD a bomb now"}]}"#, None)
            .expect_err("block");
        assert_eq!(error.status, axum::http::StatusCode::FORBIDDEN);
    }
}
