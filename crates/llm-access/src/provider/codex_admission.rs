//! Account admission using prism-codex's bounded FIFO queue. Session packing
//! happens after this choice and never limits the set of healthy accounts.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{http::StatusCode, response::Response};
use llm_access_core::store::{is_terminal_codex_auth_error, ProviderCodexRoute};
use serde_json::json;

use super::{
    codex_admission_queue::{CodexAdmissionPolicy, CodexQueueTicket},
    errors::{
        codex_all_routes_cooling_down_response, codex_all_routes_overloaded_response,
        codex_surface_error_response_with_code,
    },
    route_selection::{
        codex_model_overload_for_route, CodexRouteSelectionContext, CodexRouteSelectionDiagnostics,
    },
    usage_meta::merge_routing_diagnostics_json,
    CodexAccountCooldowns, LimitPermit, ProviderUsageMetadata, RequestLimiter, RpmLimiter,
};

// Match prism-codex's defaults. One client request shares its absolute deadline
// across all account attempts, including HTTP and first-frame WebSocket
// retries.
const MAX_WAIT: Duration = Duration::from_secs(20);
const MAX_DEPTH: usize = 64;
const AFFINITY_GRACE: Duration = Duration::from_secs(2);
const RECHECK: Duration = Duration::from_millis(250);

pub(super) struct AdmissionRequest<'a> {
    pub limiter: &'a Arc<RequestLimiter>,
    pub rpm: &'a RpmLimiter,
    pub rpm_exempt: bool,
    pub cooldowns: &'a Arc<CodexAccountCooldowns>,
    pub routes: &'a [ProviderCodexRoute],
    pub failed: &'a HashSet<String>,
    pub preferred: Option<&'a str>,
    pub session_counts: Option<&'a HashMap<String, usize>>,
    pub selection: CodexRouteSelectionContext<'a>,
}

#[derive(Default)]
struct Survey {
    available: Vec<String>,
    queue_eligible: Vec<String>,
    earliest: Option<Duration>,
    concurrency: bool,
    rpm_rejection: Option<super::RpmLimitRejection>,
    eligible: usize,
    affinity_hold: bool,
    diagnostics: CodexRouteSelectionDiagnostics,
}

fn shorter(current: Option<Duration>, next: Duration) -> Option<Duration> {
    Some(current.map_or(next, |current| current.min(next)))
}

fn survey(request: &AdmissionRequest<'_>, now: Instant) -> Survey {
    let mut result = Survey::default();
    let mut routes: Vec<_> = request.routes.iter().collect();
    routes.sort_by_key(|route| {
        (
            request.preferred != Some(route.account_name.as_str()),
            request
                .session_counts
                .and_then(|counts| counts.get(&route.account_name))
                .copied()
                .unwrap_or(0),
        )
    });
    for route in routes {
        if request.failed.contains(&route.account_name)
            || route
                .cached_error_message
                .as_deref()
                .is_some_and(is_terminal_codex_auth_error)
        {
            continue;
        }
        result.eligible += 1;
        let mut blocked = None;
        if let Some(cooldown) = request.cooldowns.cooldown_for_account(&route.account_name) {
            result.diagnostics.account_cooldown_count += 1;
            result.diagnostics.reasons.insert("account_cooldown");
            blocked = shorter(blocked, cooldown.remaining);
        }
        if let Some(cooldown) = request
            .selection
            .limit_ids_by_account
            .get(&route.account_name)
            .and_then(|limit| {
                request
                    .cooldowns
                    .cooldown_for_limit(&route.account_name, limit)
            })
        {
            result.diagnostics.model_limit_cooldown_count += 1;
            result.diagnostics.reasons.insert("model_limit_cooldown");
            blocked = Some(blocked.map_or(cooldown.remaining, |wait| wait.max(cooldown.remaining)));
        }
        if let Some((_, cooldown)) = codex_model_overload_for_route(
            request.cooldowns,
            route,
            request.selection.requested_model,
        ) {
            result.diagnostics.model_overload_cooldown_count += 1;
            result.diagnostics.reasons.insert("model_overload_cooldown");
            blocked = Some(blocked.map_or(cooldown.remaining, |wait| wait.max(cooldown.remaining)));
        }
        if let Some(wait) = blocked {
            result.earliest = shorter(result.earliest, wait);
            continue;
        }
        let rpm = request.rpm.snapshot(
            &format!("codex:{}", route.rpm_identity),
            route.account_request_rpm_limit,
            now,
        );
        let pacing = (!request.rpm_exempt && rpm.observed >= rpm.limit)
            .then(|| Duration::from_millis(rpm.retry_after_ms.max(1)));
        if let Some(retry_after) = pacing {
            if result
                .rpm_rejection
                .is_none_or(|current| retry_after < current.retry_after)
            {
                result.rpm_rejection = Some(super::RpmLimitRejection {
                    limit: rpm.limit,
                    observed: rpm.observed,
                    retry_after,
                });
            }
        }
        let scopes = request
            .limiter
            .scopes
            .lock()
            .expect("request limiter mutex poisoned");
        let scope = scopes.get(&format!("account:codex:{}", route.account_name));
        let concurrency = scope.is_some_and(|scope| {
            route
                .account_request_max_concurrency
                .filter(|limit| *limit > 0)
                .is_some_and(|limit| scope.in_flight >= limit)
        });
        let interval = route
            .account_request_min_start_interval_ms
            .filter(|ms| *ms > 0)
            .and_then(|ms| {
                scope.and_then(|scope| scope.last_start).and_then(|last| {
                    Duration::from_millis(ms).checked_sub(now.saturating_duration_since(last))
                })
            });
        drop(scopes);
        let pacing = match (pacing, interval) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
        if let Some(wait) = pacing {
            result.diagnostics.reasons.insert(
                if !request.rpm_exempt && rpm.observed >= rpm.limit {
                    "account_rpm"
                } else {
                    "account_pacing"
                },
            );
            result.earliest = shorter(result.earliest, wait);
            if request.preferred == Some(route.account_name.as_str()) && wait <= AFFINITY_GRACE {
                result.affinity_hold = true;
            }
            continue;
        }
        result.queue_eligible.push(route.account_name.clone());
        if concurrency {
            result.concurrency = true;
            result.diagnostics.account_concurrency_count += 1;
            result.diagnostics.reasons.insert("account_concurrency");
            result.affinity_hold |= request.preferred == Some(route.account_name.as_str());
        } else {
            result.available.push(route.account_name.clone());
        }
    }
    result.diagnostics.shortest_cooldown_ms = result.earliest.map(|wait| wait.as_millis() as u64);
    result
}

// Keep queue timing across failovers, and retain the completed outcome when
// adding the terminal error. The shared diagnostics merger is shallow.
fn merge_admission(meta: &mut ProviderUsageMetadata, details: serde_json::Value) {
    let mut admission = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|value| {
            value
                .get("codex_admission")
                .and_then(serde_json::Value::as_object)
                .cloned()
        })
        .unwrap_or_default();
    let wait = admission
        .get("wait_ms")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0)
        .saturating_add(
            details
                .get("wait_ms")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0),
        );
    let queued = admission
        .get("queued")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
        || details
            .get("queued")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
    if let Some(details) = details.as_object() {
        admission.extend(details.clone());
    }
    admission.insert("wait_ms".into(), json!(wait));
    admission.insert("queued".into(), json!(queued));
    merge_routing_diagnostics_json(meta, &json!({"codex_admission": admission}).to_string());
}

#[derive(Clone)]
pub(super) struct AdmissionRejection {
    pub code: &'static str,
    pub message: &'static str,
    pub retry_after_ms: u64,
}

fn refusal(
    request: &AdmissionRequest<'_>,
    survey: &Survey,
    code: Option<&'static str>,
    meta: &mut ProviderUsageMetadata,
) -> Response {
    if let Some(rejection) = survey.rpm_rejection {
        super::codex_dispatch::capture_codex_local_rpm_rejection(meta, rejection);
    }
    let wait = survey.earliest.unwrap_or(Duration::from_secs(1));
    let (status, code, message) = if let Some(code) = code {
        (
            StatusCode::TOO_MANY_REQUESTS,
            code,
            "Codex account admission queue is full or its wait budget expired",
        )
    } else if survey.eligible == 0 {
        (
            StatusCode::BAD_GATEWAY,
            "codex_no_eligible_account",
            "all eligible codex accounts failed for this request",
        )
    } else if survey.diagnostics.model_overload_cooldown_count > 0 {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "server_is_overloaded",
            "All compatible Codex routes are temporarily overloaded",
        )
    } else if survey.diagnostics.account_cooldown_count > 0
        || survey.diagnostics.model_limit_cooldown_count > 0
    {
        (
            StatusCode::TOO_MANY_REQUESTS,
            "codex_all_routes_cooling_down",
            "All compatible Codex routes are cooling down",
        )
    } else {
        (
            StatusCode::TOO_MANY_REQUESTS,
            if survey.rpm_rejection.is_some() {
                "account_rpm_limit_exceeded"
            } else {
                "account_pacing_limit"
            },
            "No Codex account capacity is available within the admission wait budget",
        )
    };
    merge_admission(
        meta,
        json!({
            "error_code": code, "retry_after_ms": wait.as_millis() as u64,
            "depth": request.limiter.codex_queue.depth(),
        }),
    );
    let mut response = if code == "server_is_overloaded" {
        codex_all_routes_overloaded_response(request.selection.endpoint, wait)
    } else if code == "codex_all_routes_cooling_down" {
        codex_all_routes_cooling_down_response(request.selection.endpoint, wait)
    } else {
        codex_surface_error_response_with_code(
            request.selection.endpoint,
            status,
            message,
            Some(code),
        )
    };
    response.headers_mut().insert(
        "retry-after",
        wait.as_millis()
            .div_ceil(1000)
            .max(1)
            .to_string()
            .parse()
            .expect("retry seconds"),
    );
    super::usage_meta::capture_error_message(meta, message);
    meta.capture_error_class(match code {
        "server_is_overloaded" => "server_overloaded",
        "account_rpm_limit_exceeded" => "account_rpm_limit",
        _ => code,
    });
    let error_body = match code {
        "server_is_overloaded" => {
            super::errors::codex_all_routes_overloaded_body(request.selection.endpoint)
        },
        "codex_all_routes_cooling_down" => {
            super::errors::codex_all_routes_cooling_down_body(request.selection.endpoint)
        },
        _ => super::errors::codex_surface_error_body_with_code(
            request.selection.endpoint,
            status,
            message,
            Some(code),
        ),
    };
    super::usage_meta::capture_error_body(meta, &error_body);
    response.extensions_mut().insert(AdmissionRejection {
        code,
        message,
        retry_after_ms: wait.as_millis() as u64,
    });
    response.extensions_mut().insert(survey.diagnostics.clone());
    response
}

pub(super) async fn admit(
    request: AdmissionRequest<'_>,
    meta: &mut ProviderUsageMetadata,
) -> Result<(ProviderCodexRoute, LimitPermit, CodexRouteSelectionDiagnostics), Response> {
    let deadline = meta.started_at + MAX_WAIT;
    let started = Instant::now();
    let queue = &request.limiter.codex_queue;
    let policy = CodexAdmissionPolicy {
        max_wait: MAX_WAIT,
        max_depth: MAX_DEPTH,
        affinity_grace: AFFINITY_GRACE,
    };
    let mut ticket: Option<CodexQueueTicket> = None;
    loop {
        let changed = queue.capacity_changed().notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let now = Instant::now();
        let survey = survey(&request, now);
        let chosen = match &ticket {
            Some(ticket) if now < deadline => {
                queue.update_eligible(ticket.seq(), &survey.queue_eligible);
                queue.claim(ticket.seq(), &survey.available, now)
            },
            Some(_) => None,
            None if queue.is_empty() && !survey.affinity_hold => survey.available.first().cloned(),
            None => None,
        };
        if let Some(route) = chosen.and_then(|name| {
            request
                .routes
                .iter()
                .find(|route| route.account_name == name)
        }) {
            if let Ok(mut permit) = request.limiter.try_acquire(
                format!("account:codex:{}", route.account_name),
                route.account_request_max_concurrency,
                route.account_request_min_start_interval_ms,
            ) {
                match super::codex_capacity_routing::reserve_account_rpm(
                    request.rpm,
                    &format!("codex:{}", route.rpm_identity),
                    route.account_request_rpm_limit,
                    request.rpm_exempt,
                    now,
                ) {
                    Ok(reservation) => permit.codex_rpm = reservation,
                    Err(_) => {
                        drop(permit);
                        continue;
                    },
                }
                merge_admission(
                    meta,
                    json!({
                        "queued": ticket.is_some(), "wait_ms": started.elapsed().as_millis() as u64,
                        "affinity_preserved": request.preferred == Some(route.account_name.as_str()),
                        "budget_ms": policy.max_wait.as_millis() as u64,
                    }),
                );
                return Ok((route.clone(), permit, survey.diagnostics));
            }
        }
        let cannot_recover = survey.available.is_empty()
            && !survey.concurrency
            && survey
                .earliest
                .is_none_or(|remaining| now + remaining > deadline);
        if survey.eligible == 0 || cannot_recover || now >= deadline {
            merge_admission(
                meta,
                json!({
                    "queued": ticket.is_some(), "wait_ms": started.elapsed().as_millis() as u64,
                    "outcome": if now >= deadline { "timeout" } else { "pool_unavailable" },
                }),
            );
            return Err(refusal(
                &request,
                &survey,
                (now >= deadline).then_some("codex_admission_timeout"),
                meta,
            ));
        }
        if ticket.is_none() {
            if !policy.is_enabled() {
                return Err(refusal(&request, &survey, None, meta));
            }
            ticket = queue.enqueue(
                request.preferred.filter(|_| survey.affinity_hold),
                survey.queue_eligible.clone(),
                policy,
                now,
            );
            if ticket.is_none() {
                return Err(refusal(&request, &survey, Some("codex_admission_queue_full"), meta));
            }
            merge_admission(
                meta,
                json!({
                    "queued": true, "depth": queue.depth(),
                    "affinity_bound_waiters": queue.affinity_bound_waiters(now),
                    "affinity_waiters_by_account": queue.affinity_waiters_by_account(now),
                }),
            );
        }
        let delay = survey
            .earliest
            .unwrap_or(RECHECK)
            .min(RECHECK)
            .min(deadline.saturating_duration_since(now))
            .max(Duration::from_millis(1));
        tokio::select! {
            _ = changed => {},
            _ = tokio::time::sleep(delay) => {},
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fixture {
        limiter: Arc<RequestLimiter>,
        rpm: RpmLimiter,
        cooldowns: Arc<CodexAccountCooldowns>,
        routes: Vec<ProviderCodexRoute>,
        failed: HashSet<String>,
        limits: HashMap<String, String>,
    }

    impl Fixture {
        fn new() -> Self {
            let mut route = super::super::tests::codex_route_for_account("a", "token");
            route.account_request_max_concurrency = Some(1);
            route.account_request_rpm_limit = 1;
            Self {
                limiter: Arc::default(),
                rpm: RpmLimiter::default(),
                cooldowns: Arc::default(),
                routes: vec![route],
                failed: HashSet::new(),
                limits: HashMap::new(),
            }
        }

        fn request(&self) -> AdmissionRequest<'_> {
            AdmissionRequest {
                limiter: &self.limiter,
                rpm: &self.rpm,
                rpm_exempt: false,
                cooldowns: &self.cooldowns,
                routes: &self.routes,
                failed: &self.failed,
                preferred: Some("a"),
                session_counts: None,
                selection: CodexRouteSelectionContext {
                    endpoint: "/v1/responses",
                    requested_model: Some("gpt-5.5"),
                    limit_ids_by_account: &self.limits,
                },
            }
        }

        fn meta() -> ProviderUsageMetadata {
            ProviderUsageMetadata::synthetic_request("POST", "/v1/responses")
        }

        fn occupied(&self) -> LimitPermit {
            self.limiter
                .try_acquire("account:codex:a".into(), Some(1), None)
                .expect("valid Codex regression fixture")
        }
    }

    #[tokio::test]
    async fn wakes_when_a_concurrency_permit_is_released_and_reserves_rpm_once() {
        let fixture = Fixture::new();
        let held = fixture.occupied();
        let mut meta = Fixture::meta();
        let release = async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            assert_eq!(fixture.limiter.codex_queue.depth(), 1);
            drop(held);
        };
        let (result, ()) = tokio::join!(admit(fixture.request(), &mut meta), release);
        let (route, permit, _) = result.expect("valid Codex regression fixture");
        assert_eq!(route.account_name, "a");
        assert_eq!(fixture.rpm.snapshot("codex:a", 1, Instant::now()).observed, 1);
        assert!(fixture.limiter.codex_queue.is_empty());
        drop(permit);
        assert_eq!(fixture.rpm.snapshot("codex:a", 1, Instant::now()).observed, 0);
        assert!(meta
            .routing_diagnostics_json
            .as_deref()
            .expect("valid Codex regression fixture")
            .contains("\"queued\":true"));
    }

    #[tokio::test]
    async fn waits_for_a_short_cooldown_but_not_one_outside_the_remaining_budget() {
        let fixture = Fixture::new();
        fixture
            .cooldowns
            .mark_model_overload_cooldown("a", "gpt-5.5", Duration::from_millis(40));
        let mut meta = Fixture::meta();
        let before = Instant::now();
        let (_, permit, _) = admit(fixture.request(), &mut meta)
            .await
            .expect("valid Codex regression fixture");
        assert!(before.elapsed() >= Duration::from_millis(30));
        drop(permit);
        fixture
            .cooldowns
            .mark_model_overload_cooldown("a", "gpt-5.5", Duration::from_secs(60));
        let before = Instant::now();
        let response = admit(fixture.request(), &mut meta)
            .await
            .err()
            .expect("valid Codex regression fixture");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(meta.error_class.as_deref(), Some("server_overloaded"));
        assert!(before.elapsed() < Duration::from_secs(1));
        assert!(fixture.limiter.codex_queue.is_empty());
    }

    #[tokio::test]
    async fn cooldown_detours_immediately_and_failed_accounts_are_never_revisited() {
        let mut fixture = Fixture::new();
        fixture
            .routes
            .push(super::super::tests::codex_route_for_account("b", "token-b"));
        fixture
            .cooldowns
            .mark_model_overload_cooldown("a", "gpt-5.5", Duration::from_secs(60));
        let mut meta = Fixture::meta();
        let before = Instant::now();
        let (route, permit, _) = admit(fixture.request(), &mut meta)
            .await
            .expect("valid Codex regression fixture");
        assert_eq!(route.account_name, "b");
        assert!(before.elapsed() < Duration::from_secs(1));
        drop(permit);
        fixture.failed.insert("b".into());
        let response = admit(fixture.request(), &mut meta)
            .await
            .err()
            .expect("valid Codex regression fixture");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn cancellation_removes_the_waiter_without_spending_rpm() {
        let fixture = Fixture::new();
        let held = fixture.occupied();
        let mut meta = Fixture::meta();
        let result =
            tokio::time::timeout(Duration::from_millis(30), admit(fixture.request(), &mut meta))
                .await;
        assert!(result.is_err());
        assert!(fixture.limiter.codex_queue.is_empty());
        assert_eq!(fixture.rpm.snapshot("codex:a", 1, Instant::now()).observed, 0);
        drop(held);
    }

    #[tokio::test]
    async fn retries_share_the_original_deadline_and_timeout_has_its_own_error_class() {
        let fixture = Fixture::new();
        let _held = fixture.occupied();
        let mut meta = Fixture::meta();
        meta.started_at = Instant::now() - MAX_WAIT + Duration::from_millis(40);
        let before = Instant::now();
        let response = admit(fixture.request(), &mut meta)
            .await
            .err()
            .expect("valid Codex regression fixture");
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(meta.error_class.as_deref(), Some("codex_admission_timeout"));
        assert!(before.elapsed() < Duration::from_secs(1));
        assert!(fixture.limiter.codex_queue.is_empty());
        let diagnostics: serde_json::Value = serde_json::from_str(
            meta.routing_diagnostics_json
                .as_deref()
                .expect("valid Codex regression fixture"),
        )
        .expect("valid Codex regression fixture");
        assert_eq!(diagnostics["codex_admission"]["queued"], true);
        assert!(
            diagnostics["codex_admission"]["wait_ms"]
                .as_u64()
                .expect("valid Codex regression fixture")
                >= 20
        );
        assert_eq!(diagnostics["codex_admission"]["error_code"], "codex_admission_timeout");
    }

    #[tokio::test]
    async fn full_queue_refuses_without_allocating_another_waiter() {
        let fixture = Fixture::new();
        let _held = fixture.occupied();
        let policy = CodexAdmissionPolicy {
            max_wait: MAX_WAIT,
            max_depth: MAX_DEPTH,
            affinity_grace: AFFINITY_GRACE,
        };
        let tickets: Vec<_> = (0..MAX_DEPTH)
            .map(|_| {
                fixture
                    .limiter
                    .codex_queue
                    .enqueue(None, vec!["a".into()], policy, Instant::now())
                    .expect("valid Codex regression fixture")
            })
            .collect();
        let mut meta = Fixture::meta();
        let response = admit(fixture.request(), &mut meta)
            .await
            .err()
            .expect("valid Codex regression fixture");
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(meta.error_class.as_deref(), Some("codex_admission_queue_full"));
        assert_eq!(fixture.limiter.codex_queue.depth(), MAX_DEPTH);
        drop(tickets);
        assert!(fixture.limiter.codex_queue.is_empty());
    }

    #[tokio::test]
    async fn rpm_is_reserved_atomically_and_exempt_keys_can_bypass_a_full_window() {
        let fixture = Fixture::new();
        fixture
            .rpm
            .try_reserve("codex:a", 1, Instant::now())
            .expect("valid Codex regression fixture")
            .commit();
        let mut meta = Fixture::meta();
        let response = admit(fixture.request(), &mut meta)
            .await
            .err()
            .expect("valid Codex regression fixture");
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(meta.error_class.as_deref(), Some("account_rpm_limit"));
        let mut request = fixture.request();
        request.rpm_exempt = true;
        let (_, permit, _) = admit(request, &mut meta)
            .await
            .expect("valid Codex regression fixture");
        assert!(permit.codex_rpm.is_none());
        assert_eq!(fixture.rpm.snapshot("codex:a", 1, Instant::now()).observed, 1);
    }
}
