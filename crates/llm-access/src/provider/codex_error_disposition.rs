//! Dispatch policy derived from Codex upstream error classes.

use std::time::Duration;

use axum::http::StatusCode;

use super::{
    codex_upstream_error::{CodexClassifiedUpstreamError, CodexUpstreamErrorClass},
    CODEX_QUOTA_EXHAUSTION_COOLDOWN,
};

pub(crate) const CODEX_SERVER_OVERLOADED_COOLDOWN_DEFAULT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CodexErrorDisposition {
    ReturnToClient { strict_session_block: bool },
    FailoverWithCooldown { cooldown: Duration },
    Failover,
}

impl CodexErrorDisposition {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ReturnToClient {
                strict_session_block: true,
            } => "return_to_client_block_session",
            Self::ReturnToClient {
                strict_session_block: false,
            } => "return_to_client",
            Self::FailoverWithCooldown {
                ..
            } => "failover_with_cooldown",
            Self::Failover => "failover",
        }
    }
}

pub(crate) fn codex_error_disposition(
    error: &CodexClassifiedUpstreamError,
) -> CodexErrorDisposition {
    // A forbidden upstream call is a routing failure, even when its error
    // envelope resembles a content-policy rejection. It cannot establish a
    // permanent ban for the caller's session.
    if error.status == StatusCode::FORBIDDEN {
        return CodexErrorDisposition::Failover;
    }
    // `response.incomplete` is a deterministic model-turn outcome, not an
    // unhealthy account signal. The classifier records its reason in
    // `machine_code`; other stream failures leave that field empty.
    if error.class == CodexUpstreamErrorClass::Stream && error.machine_code.is_some() {
        return CodexErrorDisposition::ReturnToClient {
            strict_session_block: false,
        };
    }
    match error.class {
        CodexUpstreamErrorClass::CyberPolicy | CodexUpstreamErrorClass::PolicyViolation => {
            CodexErrorDisposition::ReturnToClient {
                strict_session_block: true,
            }
        },
        CodexUpstreamErrorClass::ContextWindowExceeded
        | CodexUpstreamErrorClass::MisalignmentPolicyViolation
        | CodexUpstreamErrorClass::InvalidRequest
        | CodexUpstreamErrorClass::InvalidPrompt
        | CodexUpstreamErrorClass::FlexUnavailable
        | CodexUpstreamErrorClass::UsageNotIncluded => CodexErrorDisposition::ReturnToClient {
            strict_session_block: false,
        },
        CodexUpstreamErrorClass::QuotaExceeded => CodexErrorDisposition::FailoverWithCooldown {
            cooldown: CODEX_QUOTA_EXHAUSTION_COOLDOWN,
        },
        CodexUpstreamErrorClass::ServerOverloaded => CodexErrorDisposition::FailoverWithCooldown {
            cooldown: CODEX_SERVER_OVERLOADED_COOLDOWN_DEFAULT,
        },
        CodexUpstreamErrorClass::Retryable
            if error.limit_id.is_some() || error.retry_after.is_some() =>
        {
            CodexErrorDisposition::FailoverWithCooldown {
                cooldown: error.retry_after.unwrap_or(CODEX_QUOTA_EXHAUSTION_COOLDOWN),
            }
        },
        CodexUpstreamErrorClass::Retryable
        | CodexUpstreamErrorClass::RemoteContentTimeout
        | CodexUpstreamErrorClass::Stream => CodexErrorDisposition::Failover,
        CodexUpstreamErrorClass::UnexpectedStatus => CodexErrorDisposition::ReturnToClient {
            strict_session_block: false,
        },
    }
}
