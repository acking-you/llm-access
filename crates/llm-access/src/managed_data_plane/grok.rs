//! Private, credential-free Grok Build views on the owning data plane.
//! The activity path never opens a DB connection or contacts an upstream.

use std::{collections::HashMap, sync::Arc, time::Instant};

use axum::{
    extract::{DefaultBodyLimit, Path, State},
    http::{header, HeaderMap},
    response::{IntoResponse, Response},
    routing::{get, patch, post},
    Json, Router,
};
use llm_access_core::{
    rpm_limiter::RpmLimiter,
    store::{
        ManagedAccount, ManagedAccountProvider as Provider, ManagedAccountRoute, OAuthProvider,
        OAuthSession, DEFAULT_CURSOR_REQUEST_RPM_LIMIT,
    },
};
use llm_access_store::postgres::PostgresControlRepository;
use serde::Deserialize;
use serde_json::{json, Value};

use super::{account_pool::ACCOUNT_SCOPE, dispatch_snapshot::ManagedDispatchCache, AppState};
use crate::{
    admin::{self, ensure_admin_access, now_ms, AdminHttpError},
    provider::RequestLimiter,
    ManagedAccountAdminState,
};

mod schedule;
pub use schedule::RefreshSchedule;

#[derive(Clone)]
struct Console {
    admin: ManagedAccountAdminState,
    repository: Arc<PostgresControlRepository>,
    dispatch: Arc<ManagedDispatchCache>,
    requests: Arc<RequestLimiter>,
    rpm: Arc<RpmLimiter>,
    schedule: RefreshSchedule,
}

/// Mount only on the Cursor/Grok listener, inside its normal post-write
/// dispatch refresh middleware. The OAuth registry owns the separate bind.
pub fn router(
    state: &AppState,
    repository: Arc<PostgresControlRepository>,
    schedule: RefreshSchedule,
) -> Router {
    let console = Console {
        admin: state.admin.clone(),
        repository,
        dispatch: state.dispatch.clone(),
        requests: state.request_limiter.clone(),
        rpm: state.rpm_limiter.clone(),
        schedule,
    };
    Router::new()
        .route("/admin/cursor-gateway/grok/accounts", get(inventory))
        .route("/admin/cursor-gateway/grok/activity", get(activity))
        .route("/admin/cursor-gateway/grok/accounts/{name}", patch(update))
        .route("/admin/cursor-gateway/grok/accounts/{name}/sync", post(sync))
        .layer(DefaultBodyLimit::max(4096))
        .with_state(console)
}

#[derive(Debug)]
pub(super) struct AccountLimit {
    name: String,
    rpm: u64,
    enabled: bool,
    key_count: usize,
}

pub(super) fn limits<'a>(
    accounts: &[ManagedAccount],
    routes: impl Iterator<Item = &'a [ManagedAccountRoute]>,
) -> Arc<[AccountLimit]> {
    let mut counts: HashMap<&str, usize> = HashMap::new();
    for group in routes {
        let names = group
            .iter()
            .filter(|r| r.upstream_provider == Provider::Grok)
            .map(|r| r.account_name.as_str())
            .collect::<std::collections::HashSet<_>>();
        for name in names {
            *counts.entry(name).or_default() += 1;
        }
    }
    accounts
        .iter()
        .filter(|a| a.upstream_provider == Provider::Grok)
        .map(|a| AccountLimit {
            name: a.name.clone(),
            rpm: a.request_rpm_limit,
            enabled: a.status == "active",
            key_count: counts.get(a.name.as_str()).copied().unwrap_or_default(),
        })
        .collect::<Vec<_>>()
        .into()
}

fn samples(
    limits: &[AccountLimit],
    rpm: &RpmLimiter,
    requests: &RequestLimiter,
    now: Instant,
) -> Vec<Value> {
    let loads =
        rpm.load_snapshots(ACCOUNT_SCOPE, limits.iter().map(|a| (a.name.as_str(), a.rpm)), now);
    let concurrent = requests.account_loads(ACCOUNT_SCOPE, limits.iter().map(|a| a.name.as_str()));
    limits.iter().zip(loads).zip(concurrent).map(|((a, load), in_flight)| json!({
        "name":a.name,"limit":a.rpm,"key_count":a.key_count,"enabled":a.enabled,
        "started":load.started,"pending":load.pending,"retry_after_ms":load.retry_after_ms,"in_flight":in_flight
    })).collect()
}

/// A low-allowance check can close or reopen a weekly window before the
/// next full catalog pass. Publish once per pass when eligibility changes.
pub fn window_changed(cache: &ManagedDispatchCache, account: &ManagedAccount) -> bool {
    let current = cache.grok_allowance(&account.name);
    eligibility_changed(current.as_ref(), account)
}

fn eligibility_changed(
    published: Option<&llm_access_core::store::ManagedAccountModelQuota>,
    account: &ManagedAccount,
) -> bool {
    if account.upstream_provider != Provider::Grok
        || account.status != "active"
        || account.upstream_snapshot_error.is_some()
    {
        return false;
    }
    let Some(usage) = account
        .upstream_snapshot
        .as_ref()
        .and_then(|s| s.usage.as_ref())
    else {
        return false;
    };
    let Some(used) = usage
        .credit_usage_percent
        .filter(|n| n.is_finite() && *n >= 0.0)
    else {
        return false;
    };
    published.is_none_or(|q| {
        q.reset_at != usage.period_end || (q.remaining_fraction == Some(0.0)) != (used >= 100.0)
    })
}

type Reply = Result<Response, AdminHttpError>;

fn private(value: Value) -> Response {
    ([(header::CACHE_CONTROL, "private, no-store")], Json(value)).into_response()
}

async fn activity(State(state): State<Console>, headers: HeaderMap) -> Reply {
    ensure_admin_access(&headers)?;
    let (generation, limits) = state.dispatch.grok_limits();
    Ok(private(json!({
        "accounts":samples(&limits, &state.rpm, &state.requests, Instant::now()),
        "generated_at":now_ms(),"schedule":state.schedule.snapshot(),
        "generation":generation,
    })))
}

// Do not serialize a storage row or arbitrary metadata, warnings or failures.
// A missing allowance must remain unknown even when the account is enabled.
fn account_view(a: &ManagedAccount) -> Value {
    let snapshot = a.upstream_snapshot.as_ref();
    let usage = snapshot.and_then(|s| s.usage.as_ref());
    let email = a
        .email
        .as_ref()
        .or_else(|| snapshot.and_then(|s| s.identity.email.as_ref()));
    let catalog = snapshot
        .map(|s| {
            s.models
                .iter()
                .take(128)
                .map(|m| &m.model_id)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    json!({
        "name":a.name,"label":a.label,"email":email,"status":a.status,"has_login":a.has_access_token,
        "plan":snapshot.and_then(|s| s.plan.as_ref()?.name.as_ref()),
        "models":catalog,"rpm_limit":a.request_rpm_limit,"max_concurrency":a.request_max_concurrency,
        "automatic":a.auto_reset_rate_limit_enabled,"updated_at":a.updated_at_ms,
        "observed_at":a.upstream_snapshot_at_ms,"sync_failed":a.upstream_snapshot_error.is_some(),
        "billing":usage.map(|u| json!({
            "used_percent":u.credit_usage_percent,"period":u.period_type,
            "start":u.period_start,"end":u.period_end,
            "prepaid_cents":u.prepaid_balance_cents,
            "included_limit_cents":u.included_limit_cents,"included_used_cents":u.included_used_cents,
        }))
    })
}

fn login_view(session: &OAuthSession) -> Value {
    json!({
        "id":session.id, "account":session.binding.as_ref().map(|b| &b.account_name),
        "email":session.metadata["email"].as_str(), "status":session.status,
        "created_at":session.created_at_ms,"checked_at":session.checked_at_ms,
        "needs_attention":session.last_error.is_some(),
    })
}

fn inventory_view(accounts: &[ManagedAccount], sessions: &[OAuthSession]) -> Value {
    let accounts = accounts
        .iter()
        .filter(|a| a.upstream_provider == Provider::Grok)
        .map(account_view)
        .collect::<Vec<_>>();
    let logins = sessions
        .iter()
        .filter(|s| {
            s.provider == OAuthProvider::Grok && (s.binding.is_some() || s.status == "active")
        })
        .map(login_view)
        .collect::<Vec<_>>();
    json!({"accounts":accounts,"logins":logins,"default_rpm":DEFAULT_CURSOR_REQUEST_RPM_LIMIT,"generated_at":now_ms()})
}

async fn inventory(State(state): State<Console>, headers: HeaderMap) -> Reply {
    ensure_admin_access(&headers)?;
    let accounts = state
        .admin
        .managed_account_store
        .list_managed_accounts()
        .await
        .map_err(|_| admin::internal_error("Grok accounts unavailable"))?;
    let sessions = state
        .repository
        .list_oauth_sessions()
        .await
        .map_err(|_| admin::internal_error("Grok OAuth registry unavailable"))?;
    Ok(private(inventory_view(&accounts, &sessions)))
}

async fn current(state: &Console, name: &str) -> Result<ManagedAccount, AdminHttpError> {
    state
        .admin
        .managed_account_store
        .get_managed_account(name)
        .await
        .map_err(|_| admin::internal_error("Cannot read Grok account"))?
        .filter(|a| a.upstream_provider == Provider::Grok)
        .ok_or_else(|| admin::not_found("Grok account not found"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    expected_updated_at: i64,
    rpm_limit: Option<u64>,
    status: Option<String>,
}

impl Policy {
    fn validate(&self, account: &ManagedAccount) -> Result<(), AdminHttpError> {
        if self.expected_updated_at != account.updated_at_ms {
            return Err(admin::conflict("Grok account changed; reload and retry"));
        }
        if let Some(rpm) = self.rpm_limit {
            admin::validate_rpm_limit("rpm_limit", rpm)?;
        }
        if let Some(status) = &self.status {
            if admin::normalize_status(status)? != *status {
                return Err(admin::bad_request("Invalid Grok status"));
            }
            if status == "active" && !account.has_access_token {
                return Err(admin::conflict("Sign in before enabling this account"));
            }
        } else if self.rpm_limit.is_none() {
            return Err(admin::bad_request("No policy changes"));
        }
        Ok(())
    }
}

async fn update(
    State(state): State<Console>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Json(body): Json<Policy>,
) -> Reply {
    ensure_admin_access(&headers)?;
    body.validate(&current(&state, &name).await?)?;
    let saved = state
        .repository
        .update_grok_policy(
            &name,
            body.expected_updated_at,
            body.rpm_limit,
            body.status.as_deref(),
            now_ms(),
        )
        .await
        .map_err(|_| admin::internal_error("Cannot update Grok policy"))?;
    if !saved {
        return Err(admin::conflict("Grok account changed; reload and retry"));
    }
    Ok(private(json!({"saved":true})))
}

async fn sync(State(state): State<Console>, headers: HeaderMap, Path(name): Path<String>) -> Reply {
    ensure_admin_access(&headers)?;
    let account = current(&state, &name).await?;
    if account.status != "active" || !account.has_access_token {
        return Err(admin::conflict("Only active Grok accounts can refresh"));
    }
    // Share the maintenance lock, but never redeem a reset credit from this
    // operation.
    let service = state
        .admin
        .grok_reset_service()
        .ok_or_else(|| admin::internal_error("Grok maintenance unavailable"))?;
    let updated = service
        .refresh(&name, false)
        .await
        .map_err(|_| admin::internal_error("Grok allowance refresh failed"))?;
    Ok(private(account_view(&updated)))
}

#[cfg(test)]
mod tests;
