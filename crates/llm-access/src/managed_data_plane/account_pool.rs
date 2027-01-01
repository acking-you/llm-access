//! Cursor-specific candidate ordering over shared llm-access account policy.

use std::{
    sync::{Arc, Mutex},
    time::Instant,
};

use llm_access_core::{
    rpm_limiter::{RpmLimitRejection, RpmLimiter, RpmReservation},
    store::{AuthenticatedKey, ManagedAccountProvider, ManagedAccountRoute},
};
use llm_access_managed_protocol::{
    managed_auth::decode_route_credential,
    provider::{ManagedAccountPoolError, ManagedCredential, ManagedRequestLease},
};

use crate::{
    managed_data_plane::{dispatch_snapshot::ManagedDispatchCache, error::duration_secs_ceil},
    provider::{LimitPermit, LimitRejection, RequestLimiter},
};

pub(super) const ACCOUNT_SCOPE: &str = "account:cursor:";

impl ManagedRequestLease for LimitPermit {}

/// The first slot remains pending during OAuth preparation. Dropping this
/// lease before sending cancels that slot. A credential replay shares the
/// concurrency permit but must earn a second RPM slot.
struct GrokLease<F> {
    _permit: LimitPermit,
    limiter: Arc<RpmLimiter>,
    scope: String,
    limit: u64,
    first: Mutex<Option<RpmReservation>>,
    current_limit: F,
}

impl<F: Fn() -> Option<u64> + Send + Sync> ManagedRequestLease for GrokLease<F> {
    fn begin_upstream(&self) -> Result<(), ManagedAccountPoolError> {
        let first = self.first.lock().unwrap_or_else(|e| e.into_inner()).take();
        // An operator may have paused the account or lowered its cap while
        // a credential refresh was in flight. Do not send on a retired route.
        let current = (self.current_limit)().ok_or_else(|| ManagedAccountPoolError {
            status: 503,
            message: "Grok account route changed before dispatch".into(),
            retry_after_secs: None,
        })?;
        let start = match first.filter(|_| current == self.limit) {
            Some(start) => start,
            None => self
                .limiter
                .try_reserve(&self.scope, current, Instant::now())
                .map_err(rpm_rejection)?,
        };
        start.commit();
        Ok(())
    }
}

/// Request-local candidate pool backed by shared key/group/account records.
pub struct SharedManagedAccountPool {
    key_id: String,
    dispatch: Arc<ManagedDispatchCache>,
    credential_refresher: Arc<crate::managed_credential_refresh::ManagedCredentialRefresher>,
    request_limiter: Arc<RequestLimiter>,
    rpm_limiter: Arc<RpmLimiter>,
    candidates: Vec<(ManagedAccountRoute, ManagedCredential)>,
    model_catalogs: std::collections::HashMap<String, Arc<[String]>>,
}

impl SharedManagedAccountPool {
    /// Resolve and validate all candidates for one authenticated key.
    pub fn load(
        key: AuthenticatedKey,
        dispatch: Arc<ManagedDispatchCache>,
        credential_refresher: Arc<crate::managed_credential_refresh::ManagedCredentialRefresher>,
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
            key_id: key.key_id,
            model_catalogs: dispatch.account_model_catalogs(),
            dispatch,
            credential_refresher,
            request_limiter,
            rpm_limiter,
            candidates,
        })
    }

    /// First route's shared key/group policy. Every candidate for one key is
    /// assembled from the same key-route record.
    pub fn policy(&self) -> Option<&ManagedAccountRoute> {
        self.candidates.first().map(|(route, _)| route)
    }
}


impl llm_access_managed_protocol::provider::NativeManagedAccountPool for SharedManagedAccountPool {
    fn model_quota(
        &self,
        account_name: &str,
        model: &str,
    ) -> Option<llm_access_core::store::ManagedAccountModelQuota> {
        self.dispatch.account_model_quota(account_name, model)
    }

    fn model_catalog(&self, account_name: &str) -> Option<Arc<[String]>> {
        self.model_catalogs.get(account_name).cloned()
    }

    fn candidates(&self, upstream: ManagedAccountProvider) -> Vec<ManagedCredential> {
        self.candidates
            .iter()
            .filter(|(_, credential)| credential.upstream == upstream)
            .map(|(_, credential)| credential.clone())
            .collect()
    }

    fn try_acquire(
        &self,
        account_name: &str,
    ) -> Result<Arc<dyn ManagedRequestLease>, ManagedAccountPoolError> {
        let route = self
            .candidates
            .iter()
            .find(|(route, _)| route.account_name == account_name)
            .map(|(route, _)| route)
            .ok_or_else(|| ManagedAccountPoolError {
                status: 503,
                message: "Cursor account is no longer eligible for this request".into(),
                retry_after_secs: None,
            })?;

        let scope = format!("{ACCOUNT_SCOPE}{}", route.account_name);
        let reservation = self
            .rpm_limiter
            .try_reserve(
                &scope,
                route.account_request_rpm_limit,
                Instant::now(),
            )
            .map_err(rpm_rejection)?;
        let permit = self
            .request_limiter
            .try_acquire(
                scope.clone(),
                route.account_request_max_concurrency,
                route.account_request_min_start_interval_ms,
            )
            .map_err(limit_rejection)?;
        if route.upstream_provider == ManagedAccountProvider::Grok {
            let cache = Arc::clone(&self.dispatch);
            let key = self.key_id.clone();
            let name = route.account_name.clone();
            return Ok(Arc::new(GrokLease {
                current_limit: move || {
                    let routes = cache.routes_for_key(&key)?;
                    let current = routes.iter().find(|r| {
                        r.account_name == name
                            && r.upstream_provider == ManagedAccountProvider::Grok
                    })?;
                    Some(current.account_request_rpm_limit)
                },
                _permit: permit,
                limiter: Arc::clone(&self.rpm_limiter),
                scope,
                limit: route.account_request_rpm_limit,
                first: Mutex::new(Some(reservation)),
            }));
        }
        reservation.commit();
        Ok(Arc::new(permit))
    }

    async fn refresh(
        &self,
        account_name: &str,
        rejected_access_token: &str,
    ) -> Result<Option<ManagedCredential>, ManagedAccountPoolError> {
        if !self
            .candidates
            .iter()
            .any(|(route, _)| route.account_name == account_name)
        {
            return Err(ManagedAccountPoolError {
                status: 503,
                message: "Cursor account is no longer eligible for this key".into(),
                retry_after_secs: None,
            });
        }
        let refreshed = self
            .credential_refresher
            .refresh_rejected(account_name, rejected_access_token)
            .await
            .map_err(|error| {
                tracing::warn!(
                    key_id = %self.key_id,
                    account_name,
                    error = %error,
                    "managed Cursor/Grok credential refresh failed"
                );
                ManagedAccountPoolError {
                    status: 503,
                    message: "Managed account credential refresh is temporarily unavailable".into(),
                    retry_after_secs: None,
                }
            })?;
        let Some(refreshed) = refreshed else {
            return Ok(None);
        };
        self.dispatch
            .replace_account_auth_json(account_name, &refreshed.auth_json);
        tracing::debug!(
            key_id = %self.key_id,
            account_name,
            "published refreshed credential into Cursor dispatch snapshot"
        );
        Ok(Some(refreshed.credential))
    }
}

fn credential_from_route(route: &ManagedAccountRoute) -> anyhow::Result<ManagedCredential> {
    decode_route_credential(
        &route.account_name,
        route.upstream_provider,
        &route.auth_json,
        route.proxy.clone(),
    )
}

fn rpm_rejection(rejection: RpmLimitRejection) -> ManagedAccountPoolError {
    ManagedAccountPoolError {
        status: 429,
        message: format!(
            "Cursor account RPM limit reached: observed={} limit={}",
            rejection.observed, rejection.limit
        ),
        retry_after_secs: Some(duration_secs_ceil(rejection.retry_after)),
    }
}

fn limit_rejection(rejection: LimitRejection) -> ManagedAccountPoolError {
    ManagedAccountPoolError {
        status: 429,
        message: format!(
            "Cursor account request limit reached: {} in_flight={}",
            rejection.reason, rejection.in_flight
        ),
        retry_after_secs: rejection.wait.map(duration_secs_ceil),
    }
}

#[cfg(test)]
mod tests {
    use llm_access_core::{provider::RouteStrategy, store::ManagedAccountRoute};

    use super::{
        credential_from_route, Arc, GrokLease, Instant, ManagedRequestLease, Mutex, RequestLimiter,
        RpmLimiter, ACCOUNT_SCOPE,
    };

    #[test]
    fn grok_preparation_can_cancel_but_oauth_replay_spends_an_extra_start() {
        let limiter = Arc::new(RpmLimiter::default());
        let requests = Arc::new(RequestLimiter::default());
        let scope = format!("{ACCOUNT_SCOPE}grok-a");
        let policy = std::sync::Mutex::new(Some(2_u64));
        let acquire = || GrokLease {
            current_limit: || *policy.lock().expect("test policy"),
            _permit: requests
                .try_acquire(scope.clone(), Some(1), None)
                .expect("one concurrency slot"),
            limiter: limiter.clone(),
            scope: scope.clone(),
            limit: 2,
            first: Mutex::new(Some(
                limiter
                    .try_reserve(&scope, 2, Instant::now())
                    .expect("RPM slot"),
            )),
        };
        let load = || limiter.load_snapshots(ACCOUNT_SCOPE, [("grok-a", 2)], Instant::now())[0];
        let cancelled = acquire();
        assert_eq!(load().pending, 1);
        drop(cancelled);
        assert_eq!(load().pending, 0);
        let suspended = acquire();
        *policy.lock().expect("test policy") = None;
        assert_eq!(suspended.begin_upstream().expect_err("paused").status, 503);
        drop(suspended);
        assert_eq!(load().pending, 0);
        *policy.lock().expect("test policy") = Some(2);
        let sent = acquire();
        sent.begin_upstream().expect("initial send");
        assert_eq!(load().started, 1);
        *policy.lock().expect("test policy") = Some(1);
        assert_eq!(sent.begin_upstream().expect_err("new cap").status, 429);
        assert_eq!(load().started, 1);
        *policy.lock().expect("test policy") = Some(2);
        sent.begin_upstream().expect("rotated credential replay");
        assert_eq!(load().started, 2);
        assert_eq!(sent.begin_upstream().expect_err("limited").status, 429);
        drop(sent);
        assert_eq!(load().started, 2);
        assert_eq!(load().pending, 0);
        assert!(requests.try_acquire(scope, Some(1), None).is_ok());
    }

    #[test]
    fn route_credentials_accept_the_managed_camel_case_shape() {
        let route = ManagedAccountRoute {
            account_name: "cursor-a".into(),
            upstream_provider: llm_access_core::store::ManagedAccountProvider::Cursor,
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
        assert_eq!(credential.refresh_token.as_deref(), Some("refresh-a"));
    }

    #[test]
    fn route_credentials_keep_grok_oauth_metadata() {
        let route = ManagedAccountRoute {
            account_name: "grok-a".into(),
            upstream_provider: llm_access_core::store::ManagedAccountProvider::Grok,
            account_group_id_at_event: Some("group-a".into()),
            route_strategy_at_event: RouteStrategy::Auto,
            auth_json: r#"{"access":"access-a","refresh":"refresh-a","expires_at_ms":1234,"issuer":"https://issuer.example","client_id":"fixture-client"}"#.into(),
            moderation_enabled: true,
            request_max_concurrency: Some(2),
            request_min_start_interval_ms: None,
            account_request_max_concurrency: Some(1),
            account_request_min_start_interval_ms: None,
            account_request_rpm_limit: 30,
            proxy: None,
        };
        let credential = credential_from_route(&route).expect("credential");
        assert_eq!(credential.upstream, llm_access_core::store::ManagedAccountProvider::Grok);
        assert_eq!(credential.refresh_token.as_deref(), Some("refresh-a"));
        assert_eq!(credential.expires_at_ms, Some(1234));
        assert_eq!(credential.issuer.as_deref(), Some("https://issuer.example"));
        assert_eq!(credential.client_id.as_deref(), Some("fixture-client"));
    }
}
