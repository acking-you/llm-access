//! Gateway path classification (supported POST paths, file-finalize, models)
//! and Guardian role resolution.

/// Guardian request role carried by the upstream `x-codex-guardian` header.
///
/// Current Codex retired the dedicated Guardian endpoints and routes both roles
/// through `/responses`, identifying them by this header instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodexGuardianRole {
    /// Synchronous approval review.
    Reviewer,
    /// Asynchronous content scoring.
    Classifier,
}

/// Upstream header naming the Guardian role.
pub const CODEX_GUARDIAN_HEADER: &str = "x-codex-guardian";

impl CodexGuardianRole {
    /// Wire value sent in `x-codex-guardian`.
    pub fn wire_value(self) -> &'static str {
        match self {
            Self::Reviewer => "reviewer",
            Self::Classifier => "classifier",
        }
    }

    /// Parse the role from an `x-codex-guardian` header value.
    pub fn from_wire_value(value: &str) -> Option<Self> {
        match value.trim() {
            "reviewer" => Some(Self::Reviewer),
            "classifier" => Some(Self::Classifier),
            _ => None,
        }
    }

    /// Role implied by a legacy per-role gateway path, retained for clients
    /// that still address the retired Guardian endpoints.
    pub fn from_legacy_path(path: &str) -> Option<Self> {
        match path.split('?').next() {
            Some("/v1/guardian") => Some(Self::Reviewer),
            Some("/v1/guardian-classifier") => Some(Self::Classifier),
            _ => None,
        }
    }

    /// Whether this role suppresses request-level service tier and routing
    /// hints. Codex sends reviewer traffic without either.
    pub fn suppresses_tier_and_routing(self) -> bool {
        matches!(self, Self::Reviewer)
    }
}

/// Endpoints sharing the Responses request and streaming protocol, including
/// the legacy Guardian paths the gateway still accepts from clients.
pub fn is_responses_inference_path(path: &str) -> bool {
    matches!(
        path.split('?').next(),
        Some("/v1/responses" | "/v1/guardian" | "/v1/guardian-classifier")
    )
}

/// Return whether `path` is a supported Codex POST endpoint.
///
/// Matches the fixed set of upstream POST paths (responses, chat-completions,
/// messages, code-mode search, memories, realtime, files) plus the dynamic
/// per-file upload finalize path (`/v1/files/<id>/uploaded`).
pub fn is_supported_codex_post_path(path: &str) -> bool {
    matches!(
        path,
        "/v1/responses"
            | "/v1/guardian"
            | "/v1/guardian-classifier"
            | "/v1/responses/compact"
            | "/v1/chat/completions"
            | "/v1/messages"
            | "/v1/alpha/search"
            | "/v1/memories/trace_summarize"
            | "/v1/realtime/calls"
            | "/v1/live"
            | "/v1/files"
    ) || is_codex_file_finalize_path(path)
}
fn is_codex_file_finalize_path(path: &str) -> bool {
    let Some(file_id) = path
        .strip_prefix("/v1/files/")
        .and_then(|value| value.strip_suffix("/uploaded"))
    else {
        return false;
    };
    !file_id.is_empty() && !file_id.contains('/')
}
/// Return whether the path targets the supported `/v1/models` endpoint.
pub fn is_models_path(path: &str) -> bool {
    path == "/v1/models" || path.starts_with("/v1/models?")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_guardian_paths_map_to_their_roles() {
        assert_eq!(
            CodexGuardianRole::from_legacy_path("/v1/guardian"),
            Some(CodexGuardianRole::Reviewer)
        );
        assert_eq!(
            CodexGuardianRole::from_legacy_path("/v1/guardian-classifier?x=1"),
            Some(CodexGuardianRole::Classifier)
        );
        assert_eq!(CodexGuardianRole::from_legacy_path("/v1/responses"), None);
    }

    #[test]
    fn wire_values_round_trip_and_only_reviewer_suppresses_routing() {
        for role in [CodexGuardianRole::Reviewer, CodexGuardianRole::Classifier] {
            assert_eq!(CodexGuardianRole::from_wire_value(role.wire_value()), Some(role));
        }
        assert!(CodexGuardianRole::Reviewer.suppresses_tier_and_routing());
        assert!(!CodexGuardianRole::Classifier.suppresses_tier_and_routing());
        assert_eq!(CodexGuardianRole::from_wire_value("unknown"), None);
    }
}
