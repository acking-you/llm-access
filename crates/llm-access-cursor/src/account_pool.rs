//! Cursor-specific candidate ordering over shared llm-access account policy.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use llm_access::provider::{LimitRejection, RequestLimiter};
use llm_access_core::{
    rpm_limiter::{RpmLimitRejection, RpmLimiter},
    store::{AuthenticatedKey, CursorUpstream, ProviderCursorRoute},
};
use llm_access_cursor_protocol::{
    provider::{CursorAccountPool, CursorAccountPoolError, CursorCredential, CursorRequestLease},
    providers::grok::auth::{CANONICAL_ISSUER, CLIENT_ID},
};

use crate::dispatch_snapshot::CursorDispatchCache;

/// Request-local candidate pool backed by shared key/group/account records.
pub struct SharedCursorAccountPool {
    request_limiter: Arc<RequestLimiter>,
    rpm_limiter: Arc<RpmLimiter>,
    candidates: Vec<(ProviderCursorRoute, CursorCredential)>,
}

impl SharedCursorAccountPool {
    /// Resolve and validate all candidates for one authenticated key.
    pub fn load(
        key: AuthenticatedKey,
        dispatch: Arc<CursorDispatchCache>,
        request_limiter: Arc<RequestLimiter>,
        rpm_limiter: Arc<RpmLimiter>,
    ) -> anyhow::Result<Self> {
        let resolved = dispatch.routes_for_key(&key.key_id).ok_or_else(|| {
            anyhow::anyhow!("Cursor key route is missing from the local snapshot")
        })?;
        let candidates = resolved
            .iter()
            .map(|route| {
                let credential = credential_from_route(route)?;
                Ok((route.clone(), credential))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;

        Ok(Self {
            request_limiter,
            rpm_limiter,
            candidates,
        })
    }

    /// First route's shared key/group policy. Every candidate for one key is
    /// assembled from the same key-route record.
    pub fn policy(&self) -> Option<&ProviderCursorRoute> {
        self.candidates.first().map(|(route, _)| route)
    }
}

#[async_trait]
impl CursorAccountPool for SharedCursorAccountPool {
    fn candidates(&self, upstream: CursorUpstream) -> Vec<CursorCredential> {
        self.candidates
            .iter()
            .filter(|(_, credential)| credential.upstream == upstream)
            .map(|(_, credential)| credential.clone())
            .collect()
    }

    fn try_acquire(
        &self,
        account_name: &str,
    ) -> Result<Arc<dyn CursorRequestLease>, CursorAccountPoolError> {
        let route = self
            .candidates
            .iter()
            .find(|(route, _)| route.account_name == account_name)
            .map(|(route, _)| route)
            .ok_or_else(|| CursorAccountPoolError {
                status: 503,
                message: "Cursor account is no longer eligible for this request".into(),
                retry_after_secs: None,
            })?;

        let reservation = self
            .rpm_limiter
            .try_reserve(
                &format!("account:cursor:{}", route.account_name),
                route.account_request_rpm_limit,
                Instant::now(),
            )
            .map_err(rpm_rejection)?;
        let permit = self
            .request_limiter
            .try_acquire(
                format!("account:cursor:{}", route.account_name),
                route.account_request_max_concurrency,
                route.account_request_min_start_interval_ms,
            )
            .map_err(limit_rejection)?;
        reservation.commit();
        Ok(Arc::new(permit))
    }

    async fn refresh(
        &self,
        _account_name: &str,
        _rejected_access_token: &str,
    ) -> Result<Option<CursorCredential>, CursorAccountPoolError> {
        // Managed Cursor/Grok requests are deliberately snapshot-only. Token
        // replacement is an explicit control-plane import/update operation;
        // an upstream 401 fails over to another snapshotted account without
        // reading or writing Postgres from the data-plane request.
        Ok(None)
    }
}

fn credential_from_route(route: &ProviderCursorRoute) -> anyhow::Result<CursorCredential> {
    let value: serde_json::Value = serde_json::from_str(&route.auth_json)?;
    let access_token =
        json_string(&value, &["accessToken", "access_token", "access"]).ok_or_else(|| {
            anyhow::anyhow!("Cursor gateway account `{}` has no access token", route.account_name)
        })?;
    let expires_at_ms = json_u64(&value, &["expires_at_ms", "expiresAtMs"]).or_else(|| {
        llm_access_core::store::jwt_expiry_unix_ms(&access_token)
            .and_then(|value| u64::try_from(value).ok())
    });
    let issuer = (route.upstream_provider == CursorUpstream::Grok)
        .then(|| json_string(&value, &["issuer"]).unwrap_or_else(|| CANONICAL_ISSUER.to_string()));
    let client_id = (route.upstream_provider == CursorUpstream::Grok).then(|| {
        json_string(&value, &["client_id", "clientId"]).unwrap_or_else(|| CLIENT_ID.to_string())
    });
    if issuer
        .as_deref()
        .is_some_and(|value| value != CANONICAL_ISSUER)
        || client_id.as_deref().is_some_and(|value| value != CLIENT_ID)
    {
        anyhow::bail!("Grok account `{}` has unsupported OAuth metadata", route.account_name);
    }
    Ok(CursorCredential {
        upstream: route.upstream_provider,
        account_name: route.account_name.clone(),
        access_token,
        // Refresh tokens may be retained by the control plane for manual
        // account maintenance, but are never exposed to the request path.
        refresh_token: None,
        api_key: json_string(&value, &["apiKey", "api_key"]),
        expires_at_ms,
        issuer,
        client_id,
        proxy: route.proxy.clone(),
    })
}

fn json_string(value: &serde_json::Value, fields: &[&str]) -> Option<String> {
    fields
        .iter()
        .find_map(|field| value.get(*field).and_then(serde_json::Value::as_str))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn json_u64(value: &serde_json::Value, fields: &[&str]) -> Option<u64> {
    fields
        .iter()
        .find_map(|field| value.get(*field).and_then(serde_json::Value::as_u64))
}

fn rpm_rejection(rejection: RpmLimitRejection) -> CursorAccountPoolError {
    CursorAccountPoolError {
        status: 429,
        message: format!(
            "Cursor account RPM limit reached: observed={} limit={}",
            rejection.observed, rejection.limit
        ),
        retry_after_secs: Some(duration_secs_ceil(rejection.retry_after)),
    }
}

fn limit_rejection(rejection: LimitRejection) -> CursorAccountPoolError {
    CursorAccountPoolError {
        status: 429,
        message: format!(
            "Cursor account request limit reached: {} in_flight={}",
            rejection.reason, rejection.in_flight
        ),
        retry_after_secs: rejection.wait.map(duration_secs_ceil),
    }
}

fn duration_secs_ceil(duration: Duration) -> u64 {
    duration
        .as_secs()
        .saturating_add(u64::from(duration.subsec_nanos() > 0))
        .max(1)
}

#[cfg(test)]
mod tests {
    use llm_access_core::{provider::RouteStrategy, store::ProviderCursorRoute};

    use super::{CANONICAL_ISSUER, CLIENT_ID, credential_from_route};

    #[test]
    fn route_credentials_accept_the_managed_camel_case_shape() {
        let route = ProviderCursorRoute {
            account_name: "cursor-a".into(),
            upstream_provider: llm_access_core::store::CursorUpstream::Cursor,
            account_group_id_at_event: Some("group-a".into()),
            route_strategy_at_event: RouteStrategy::Auto,
            auth_json: r#"{"accessToken":"access-a","refreshToken":"refresh-a"}"#.into(),
            moderation_enabled: true,
            request_max_concurrency: Some(2),
            request_min_start_interval_ms: None,
            account_request_max_concurrency: Some(1),
            account_request_min_start_interval_ms: None,
            account_request_rpm_limit: 30,
            proxy: None,
        };
        let credential = credential_from_route(&route).expect("credential");
        assert_eq!(credential.account_name, "cursor-a");
        assert_eq!(credential.access_token, "access-a");
        assert!(credential.refresh_token.is_none());
    }

    #[test]
    fn route_credentials_keep_grok_oauth_metadata() {
        let route = ProviderCursorRoute {
            account_name: "grok-a".into(),
            upstream_provider: llm_access_core::store::CursorUpstream::Grok,
            account_group_id_at_event: Some("group-a".into()),
            route_strategy_at_event: RouteStrategy::Auto,
            auth_json: r#"{"access":"access-a","refresh":"refresh-a","expires_at_ms":1234}"#.into(),
            moderation_enabled: true,
            request_max_concurrency: Some(2),
            request_min_start_interval_ms: None,
            account_request_max_concurrency: Some(1),
            account_request_min_start_interval_ms: None,
            account_request_rpm_limit: 30,
            proxy: None,
        };
        let credential = credential_from_route(&route).expect("credential");
        assert_eq!(credential.upstream, llm_access_core::store::CursorUpstream::Grok);
        assert_eq!(credential.expires_at_ms, Some(1234));
        assert_eq!(credential.issuer.as_deref(), Some(CANONICAL_ISSUER));
        assert_eq!(credential.client_id.as_deref(), Some(CLIENT_ID));
    }
}
