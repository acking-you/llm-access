//! A security suspension belongs to one account, independent of model
//! availability. Only consume structured upstream errors. Never match prompts
//! or free-form text.
use axum::http::StatusCode;
use llm_access_core::store::{ProviderKiroRoute, ProviderRouteStore};
use serde::Deserialize;
use serde_json::json;

use super::{
    kiro_cache_routing::annotate_selection, usage_meta::merge_routing_diagnostics_json,
    util::now_millis, ProviderUsageMetadata,
};

const REASON: &str = "TEMPORARILY_SUSPENDED";

#[derive(Deserialize)]
struct Denial<'a> {
    reason: Option<&'a str>,
    #[serde(rename = "createResponseError", borrow)]
    inner: Option<InnerDenial<'a>>,
}

#[derive(Deserialize)]
struct InnerDenial<'a> {
    reason: Option<&'a str>,
}

pub(crate) fn detected(status: StatusCode, body: &[u8]) -> bool {
    if !matches!(status, StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED) || body.len() > 64 * 1024
    {
        return false;
    }
    let Ok(denial) = serde_json::from_slice::<Denial<'_>>(body) else { return false };
    denial
        .reason
        .or_else(|| denial.inner.and_then(|inner| inner.reason))
        == Some(REASON)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Outcome {
    Disabled,
    SnapshotChanged,
    WriteFailed,
}

#[derive(Debug)]
pub(super) struct Denied;

impl std::fmt::Display for Denied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(REASON)
    }
}
impl std::error::Error for Denied {}

impl std::fmt::Display for Outcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{REASON} ({})", self.action())
    }
}
impl std::error::Error for Outcome {}

impl Outcome {
    pub(super) fn action(self) -> &'static str {
        match self {
            Self::Disabled => "account_disabled",
            Self::SnapshotChanged => "account_snapshot_changed",
            Self::WriteFailed => "account_disable_failed",
        }
    }
}

/// Serialize with token refresh. The database also checks the auth snapshot
/// atomically, so a delayed denial cannot clobber newly imported credentials.
pub(crate) async fn disable(
    route: &ProviderKiroRoute,
    store: &dyn ProviderRouteStore,
    sent_token: Option<&str>,
) -> Outcome {
    let result = async {
        let lock =
            llm_access_support::refresh_lock::account_refresh_lock("kiro", &route.account_name)?;
        let _guard = lock.lock().await;
        let Some(current) = store
            .resolve_kiro_account_route(&route.account_name)
            .await?
        else {
            return Ok(false);
        };
        if current.routing_identity != route.routing_identity || current.auth_json.is_empty() {
            return Ok(false);
        }
        if let Some(token) = sent_token {
            let auth: serde_json::Value = serde_json::from_str(&current.auth_json)?;
            if auth
                .get("accessToken")
                .or_else(|| auth.get("access_token"))
                .and_then(serde_json::Value::as_str)
                != Some(token)
            {
                return Ok(false);
            }
        } else if !route.auth_json.is_empty() && current.auth_json != route.auth_json {
            return Ok(false);
        }
        store
            .suspend_kiro_account(&route.account_name, &current.auth_json, now_millis())
            .await
    };
    let outcome = match tokio::time::timeout(std::time::Duration::from_secs(5), result).await {
        Ok(Ok(true)) => Outcome::Disabled,
        Ok(Ok(false)) => Outcome::SnapshotChanged,
        Ok(Err(_)) | Err(_) => Outcome::WriteFailed,
    };
    tracing::warn!(account = %route.account_name, reason = REASON, action = outcome.action(), "Kiro account suspension");
    outcome
}

pub(super) fn check_features(
    features: &super::kiro_capabilities::KiroRuntimeCapabilities,
) -> Result<(), super::kiro_error::KiroRouteFailure> {
    if let Some(outcome) = features.suspension {
        return Err(super::kiro_error::KiroRouteFailure::synthetic(
            StatusCode::FORBIDDEN,
            REASON.to_string(),
            super::kiro_error::KiroRouteFailureKind::Suspended(outcome),
        ));
    }
    Ok(())
}

pub(super) fn record(
    meta: &mut ProviderUsageMetadata,
    route: &ProviderKiroRoute,
    outcome: Outcome,
) {
    meta.capture_error_class("kiro_account_suspended");
    annotate_selection(meta, json!({"account_action":outcome.action(), "upstream_reason":REASON}));
    merge_routing_diagnostics_json(
        meta,
        &json!({
            "kiro_account_suspension":{
                "account":route.account_name, "reason":REASON, "scope":"account",
                "action":outcome.action(), "retry":false
            }
        })
        .to_string(),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_modeled_permission_denials_can_disable_an_account() {
        let suspended = br#"{"reason":"TEMPORARILY_SUSPENDED"}"#;
        assert!(detected(StatusCode::FORBIDDEN, suspended));
        assert!(detected(
            StatusCode::UNAUTHORIZED,
            br#"{"createResponseError":{"reason":"TEMPORARILY_SUSPENDED"}}"#
        ));
        for status in [
            StatusCode::OK,
            StatusCode::BAD_REQUEST,
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::INTERNAL_SERVER_ERROR,
        ] {
            assert!(!detected(status, suspended));
        }
        for body in [
            r#"{"message":"TEMPORARILY_SUSPENDED"}"#,
            r#"{"reason":"FEATURE_NOT_SUPPORTED"}"#,
            r#"{"reason":"INVALID_MODEL_ID"}"#,
            r#"{"reason":"TEMPORARILY_SUSPENDED_EXTRA"}"#,
            r#"{"reason":"TEMPORARILY_SUSPENDED""#,
        ] {
            assert!(!detected(StatusCode::FORBIDDEN, body.as_bytes()));
        }
    }
}
