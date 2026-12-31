//! Auxiliary decisions use the authorized main-model candidate set, the same
//! scheduler and failure handling. General review models also spend account
//! RPM.
use std::{collections::HashSet, sync::Arc, time::Duration};

use axum::http::{HeaderMap, StatusCode};
use llm_access_core::store::ProviderKiroRoute;
use llm_access_kiro::scheduler::KiroRequestScheduler;
use serde::Serialize;

use super::{call, DecisionClient, DecisionError, DecisionPolicy, DecisionUsage, CALL_TIMEOUT};
use crate::provider::{
    kiro_dispatch::{
        classify_kiro_upstream_failure, should_failover_after_kiro_route_failure,
        KiroUpstreamFailureAction,
    },
    kiro_error::{KiroRouteFailure, KiroRouteFailureKind},
    route_selection::{select_kiro_route_with_account_permit, KiroSelectionPolicy},
};

pub(in crate::provider) struct DecisionPool {
    pub rpm: Arc<crate::provider::RpmLimiter>,
    /// Already filtered by the key and active routing stage. Never re-resolve
    /// candidates using the auxiliary model name or enter another provider.
    pub routes: Vec<ProviderKiroRoute>,
    pub scheduler: Arc<KiroRequestScheduler>,
    pub ranker: Arc<crate::kiro_latency::KiroLatencyRanker>,
    pub account_attempt_limit: usize,
}

#[derive(Debug, Clone, Default, Serialize)]
pub(in crate::provider) struct RoutingUsage {
    pub account_limit: usize,
    pub account_timeout_ms: u64,
    pub total_timeout_ms: u64,
    pub selection_wait_ms: u64,
    pub stop_reason: Option<&'static str>,
    pub skipped: Vec<SkippedAccount>,
}

#[derive(Debug, Clone, Serialize)]
pub(in crate::provider) struct SkippedAccount {
    account_name: String,
    reason: &'static str,
    remaining_ms: Option<u64>,
}

pub(super) fn classify_failure(
    status: StatusCode,
    headers: &HeaderMap,
    body: &str,
    cooldown: u64,
) -> KiroRouteFailureKind {
    match classify_kiro_upstream_failure(status, headers, body, true, cooldown) {
        KiroUpstreamFailureAction::QuotaExhausted => KiroRouteFailureKind::QuotaExhausted,
        KiroUpstreamFailureAction::RateLimited {
            cooldown,
            mark_proxy,
        } => KiroRouteFailureKind::RateLimited {
            cooldown,
            mark_proxy,
        },
        KiroUpstreamFailureAction::RetryNext
        | KiroUpstreamFailureAction::RetryableStatus {
            ..
        } => KiroRouteFailureKind::RetryNext,
        KiroUpstreamFailureAction::Fatal | KiroUpstreamFailureAction::AuthRefresh => {
            KiroRouteFailureKind::Fatal
        },
    }
}

pub(super) async fn decide<P: DecisionPolicy>(
    client: &DecisionClient<'_>,
    pool: &DecisionPool,
    policy: &P,
    input: &str,
    usage: &mut DecisionUsage,
) -> Result<P::Decision, DecisionError> {
    // Aliases of one upstream identity must never become new retry accounts.
    let identities = pool
        .routes
        .iter()
        .map(|r| &r.routing_identity)
        .collect::<HashSet<_>>();
    let limit = pool.account_attempt_limit.max(1).min(identities.len());
    let per_account = if matches!(client.target, super::Target::Pool { .. }) {
        Duration::from_secs(18)
    } else {
        CALL_TIMEOUT
    };
    let total = per_account.saturating_mul(u32::try_from(limit).unwrap_or(u32::MAX));
    let deadline = tokio::time::Instant::now() + total;
    usage.routing = RoutingUsage {
        account_limit: limit,
        account_timeout_ms: per_account.as_millis() as u64,
        total_timeout_ms: total.as_millis().min(u128::from(u64::MAX)) as u64,
        stop_reason: Some("interrupted"),
        ..Default::default()
    };
    let mut failed = HashSet::new();
    let mut last_error = DecisionError::Upstream;
    for account_number in 1..=limit {
        let start = std::time::Instant::now();
        let rpm_loads = client.target.rpm().map(|rpm| {
            let scopes = pool.routes.iter().map(|route| {
                (route.routing_identity.as_str(), route.account_request_rpm_limit)
            });
            rpm.load_snapshots("kiro:", scopes, start)
        });
        for (index, route) in pool.routes.iter().enumerate() {
            let mut remaining_ms = None;
            let reason = if !route.has_review_credit()
                || !crate::provider::route_selection::credit_available(route, &pool.scheduler) {
                "no_credit"
            } else if crate::provider::kiro_capabilities::model_available(route, client.target.model()) == Some(false) {
                "model_cooldown"
            } else if let Some(load) = rpm_loads
                .as_ref()
                .and_then(|loads| loads.get(index))
                .filter(|load| load.retry_after_ms > 0)
            {
                remaining_ms = Some(load.retry_after_ms);
                "local_rpm_limit"
            } else {
                continue;
            };
            if failed.insert(route.account_name.clone()) {
                usage.routing.skipped.push(SkippedAccount {
                    account_name: route.account_name.clone(),
                    reason,
                    remaining_ms,
                });
            }
        }
        // The main request owns this permit. Reacquiring it at concurrency=1
        // would wait on ourselves. A fallback account always gets its own lease.
        let (route, _lease) = if account_number == 1
            && client.route.has_review_credit()
            && crate::provider::route_selection::credit_available(client.route, &pool.scheduler)
            && !failed.contains(&client.route.account_name)
            && identities.contains(&client.route.routing_identity)
            && pool
                .scheduler
                .cooldown_for_account(&client.route.routing_identity)
                .is_none()
        {
            (client.route.clone(), None)
        } else {
            let loads = pool.scheduler.load_snapshots(
                pool.routes
                    .iter()
                    .map(|route| route.routing_identity.as_str()),
            );
            for (route, (in_flight, _)) in pool.routes.iter().zip(loads) {
                if failed.contains(&route.account_name)
                    || usage
                        .routing
                        .skipped
                        .iter()
                        .any(|row| row.account_name == route.account_name)
                {
                    continue;
                }
                let blocker = if let Some(cooldown) =
                    pool.scheduler.cooldown_for_account(&route.routing_identity)
                {
                    Some((
                        "account_cooldown",
                        Some(cooldown.remaining.as_millis().min(u128::from(u64::MAX)) as u64),
                    ))
                } else if in_flight as u64
                    >= route
                        .account_request_max_concurrency
                        .unwrap_or(llm_access_core::store::DEFAULT_KIRO_CHANNEL_MAX_CONCURRENCY)
                        .max(1)
                {
                    Some(("local_concurrency_limit", None))
                } else {
                    None
                };
                if let Some((reason, remaining_ms)) = blocker {
                    usage.routing.skipped.push(SkippedAccount {
                        account_name: route.account_name.clone(),
                        reason,
                        remaining_ms,
                    });
                }
            }
            let selection = select_kiro_route_with_account_permit(
                &pool.scheduler,
                &pool.routes,
                &failed,
                &pool.ranker,
                None,
                None,
                KiroSelectionPolicy {
                    low_load: true,
                    rpm: client.target.rpm(),
                    session_counts: None,
                    session: None,
                },
            );
            match tokio::time::timeout_at(deadline, selection).await {
                Ok(Ok((route, lease))) => (route, Some(lease)),
                result => {
                    usage.routing.selection_wait_ms += start.elapsed().as_millis() as u64;
                    usage.routing.stop_reason = Some(if result.is_err() {
                        "selection_timeout"
                    } else {
                        "no_available_account"
                    });
                    return Err(if result.is_err() { DecisionError::Timeout } else { last_error });
                },
            }
        };
        usage.routing.selection_wait_ms += start.elapsed().as_millis() as u64;
        if tokio::time::Instant::now() >= deadline {
            usage.routing.stop_reason = Some("deadline_exhausted");
            return Err(DecisionError::Timeout);
        }
        if account_number > 1 {
            if let Some(previous) = usage.attempts.last_mut() {
                previous.next_action = Some("different_account");
            }
        }
        let account_client = DecisionClient {
            route: &route,
            route_store: client.route_store,
            seed: client.seed.clone(),
            pool: Some(pool),
            target: client.target,
        };
        let result = call(
            &account_client,
            policy,
            input,
            usage,
            account_number,
            deadline.min(tokio::time::Instant::now() + per_account),
        )
        .await;
        let error = match result {
            Ok(decision) => {
                usage.routing.stop_reason = Some("completed");
                return Ok(decision);
            },
            Err(error) => error,
        };
        last_error = error;
        let entry = usage
            .attempts
            .last_mut()
            .expect("decision attempt recorded");
        let kind = match error {
            DecisionError::Upstream | DecisionError::Timeout => entry
                .route_failure
                .unwrap_or(KiroRouteFailureKind::RetryNext),
            _ => {
                usage.routing.stop_reason = Some("terminal_decision_error");
                return Err(error);
            },
        };
        if matches!(kind, KiroRouteFailureKind::Fatal) {
            usage.routing.stop_reason = Some("terminal_upstream_error");
            return Err(error);
        }
        // An auth/hydration failure may rotate locally but cannot impose an
        // upstream-health penalty without evidence of a physical request.
        let kind = if entry.upstream_called == Some(true) {
            kind
        } else {
            KiroRouteFailureKind::RetryNext
        };
        entry.cooldown_ms = match kind {
            KiroRouteFailureKind::RateLimited {
                cooldown, ..
            }
            | KiroRouteFailureKind::RetryNextWithCooldown {
                cooldown,
            } => Some(cooldown.as_millis().min(u128::from(u64::MAX)) as u64),
            _ => entry.cooldown_ms,
        };
        let failure = KiroRouteFailure::synthetic(
            StatusCode::from_u16(entry.status_code).unwrap_or(StatusCode::BAD_GATEWAY),
            format!("Kiro decision failed: HTTP {} ({})", entry.status_code, error.reason()),
            kind,
        );
        let remains = should_failover_after_kiro_route_failure(
            &failure,
            &route,
            &pool.routes,
            &mut failed,
            client.route_store,
            &pool.scheduler,
        )
        .await;
        if !remains || account_number == limit {
            usage.routing.stop_reason =
                Some(if remains { "account_budget_exhausted" } else { "accounts_exhausted" });
            return Err(error);
        }
        entry.next_action = Some("select_next_account");
    }
    usage.routing.stop_reason = Some("no_available_account");
    Err(last_error)
}
