//! Optional native Kiro decision node for a dedicated structured-review key.

use std::{collections::HashSet, sync::Arc, time::Duration};

use axum::http::StatusCode;
use llm_access_core::{
    store::{kiro_review::Policy, AdminRuntimeConfig, AuthenticatedKey},
    usage::UsageEvent,
};
use serde::Serialize;
use serde_json::{json, Value};

use super::{
    kiro_decision::{self, DecisionClient, DecisionError, DecisionUsage},
    kiro_model::parse_kiro_billable_model_multipliers_json,
    kiro_usage::kiro_usage_event_from_meta,
    limiter::try_acquire_key_permit,
    route_selection::{select_kiro_route_with_account_permit, KiroSelectionPolicy},
    structured_review::{StructuredReviewPolicy, StructuredReviewRequest},
    LimitPermit, ProviderDispatchDeps, ProviderUsageMetadata, StructuredReviewKind,
};

/// An already admitted internal review, carried through its entire fallback.
#[derive(Clone)]
pub(super) struct ReviewKeyPermit(pub Arc<LimitPermit>);

#[derive(Debug, Clone, Serialize)]
pub(super) struct KiroReviewAttempt {
    pub protocol_attempts: super::upstream_protocol::Trace,
    pub provider_type: &'static str,
    pub key_id: String,
    pub model: Option<String>,
    pub account_name: Option<String>,
    pub summary: Option<Box<super::review_pool::Summary>>,
    pub status_code: u16,
    pub error_class: Option<&'static str>,
    pub usage_event_id: Option<String>,
    pub latency_ms: u64,
    pub global_admitted: bool,
}

impl KiroReviewAttempt {
    pub(super) fn pool_trace(&self) -> Value {
        json!({
            "summary": self.summary,
            "model": self.model,
            "account_name": self.account_name,
            "status_code": self.status_code,
            "latency_ms": self.latency_ms,
            "protocol_attempts": self.protocol_attempts,
            "usage_event_id": self.usage_event_id,
            "fallback_reason": self.error_class,
        })
    }
}

pub(super) enum KiroReviewOutcome<D> {
    Success(D),
    Failed(KiroReviewAttempt),
    AccountingFailed,
    AdmissionFailed(crate::global_request_limiter::AdmissionRejection),
}

struct ReviewInput<P> {
    receipts: Option<super::request_usage::Receipts>,
    key_id: String,
    review_id: String,
    source_key_id: String,
    review_key: AuthenticatedKey,
    kind: StructuredReviewKind,
    evidence: String,
    policy: P,
    timeout: Duration,
    account_attempt_limit: usize,
    deps: ProviderDispatchDeps,
    _review_permit: Arc<LimitPermit>,
    global_admitted: bool,
    opencode_attempt: Option<super::structured_review_opencode::OpenCodeReviewAttempt>,
    pool_policy: Option<Policy>,
    prior_pool: Option<Value>,
    sample: bool,
}

pub(super) struct KiroReviewRouting<'a> {
    pub config: &'a AdminRuntimeConfig,
    pub deps: ProviderDispatchDeps,
    pub existing_permit: Option<ReviewKeyPermit>,
    pub global_admitted: bool,
    pub opencode_attempt: Option<super::structured_review_opencode::OpenCodeReviewAttempt>,
    pub pool_policy: Option<Policy>,
    pub prior_pool: Option<Value>,
    pub sample: bool,
}

/// A detached, bounded task retains the usage ledger if the client disconnects
/// while the classifier is running. A verdict still requires typed validation.
pub(super) async fn try_first<P: StructuredReviewPolicy>(
    key_id: String,
    review: &StructuredReviewRequest<'_>,
    review_key: AuthenticatedKey,
    evidence: String,
    policy: P,
    routing: KiroReviewRouting<'_>,
) -> (KiroReviewOutcome<P::Decision>, Option<ReviewKeyPermit>) {
    let KiroReviewRouting {
        config,
        deps,
        existing_permit,
        global_admitted,
        opencode_attempt,
        pool_policy,
        prior_pool,
        sample,
    } = routing;
    let kind = policy.kind();
    let timeout = Duration::from_millis(config.kiro_thinking_guard_timeout_ms)
        .min(Duration::from_secs(if pool_policy.is_some() { 25 } else { 10 }));
    let account_attempt_limit = usize::try_from(config.account_failure_retry_limit)
        .unwrap_or(usize::MAX)
        .max(1);
    let account_attempt_limit = if sample { 1 } else { account_attempt_limit };
    let fallback_key_id = key_id.clone();
    let review_permit = if let Some(permit) = existing_permit {
        permit
    } else {
        match try_acquire_key_permit(
            &deps.request_limiter,
            &review_key,
            review_key.request_max_concurrency,
            review_key.request_min_start_interval_ms,
        ) {
            Ok(permit) => ReviewKeyPermit(Arc::new(permit)),
            Err(_) => {
                return (
                    KiroReviewOutcome::Failed(KiroReviewAttempt {
                        provider_type: "kiro",
                        key_id,
                        model: None,
            summary: None,
            account_name: None,
                        status_code: 429,
                        error_class: Some("review_key_limit"),
                        usage_event_id: None,
        protocol_attempts: Default::default(),
                        latency_ms: 0,
                        global_admitted,
                    }),
                    None,
                )
            },
        }
    };
    let input = ReviewInput {
        receipts: if sample{None}else{super::request_usage::Receipts::capture()},
        key_id,
        review_id: review.review_id.to_string(),
        source_key_id: review.source_key_id.to_owned(),
        review_key,
        kind,
        evidence,
        policy,
        timeout,
        account_attempt_limit,
        deps,
        _review_permit: review_permit.0.clone(),
        global_admitted,
        opencode_attempt,
        pool_policy,
        prior_pool,
        sample,
    };
    let outcome = match tokio::spawn(run(input)).await {
        Ok(outcome) => outcome,
        Err(_) => KiroReviewOutcome::Failed(KiroReviewAttempt {
            provider_type: "kiro",
            key_id: fallback_key_id,
            model: None,
            summary: None,
            account_name: None,
            status_code: 503,
            error_class: Some("review_kiro_task_failed"),
            usage_event_id: None,
        protocol_attempts: Default::default(),
            latency_ms: 0,
            global_admitted,
        }),
    };
    (outcome, Some(review_permit))
}

async fn run<P: StructuredReviewPolicy>(input: ReviewInput<P>) -> KiroReviewOutcome<P::Decision> {
    let started = std::time::Instant::now();
    let deadline = tokio::time::Instant::now() + input.timeout;
    let mut attempt = KiroReviewAttempt {
        provider_type: "kiro",
        key_id: input.key_id.clone(),
        model: None,
            summary: None,
            account_name: None,
        status_code: 503,
        error_class: Some("review_kiro_unavailable"),
        usage_event_id: None,
        protocol_attempts: Default::default(),
        latency_ms: 0,
        global_admitted: input.global_admitted,
    };

    let setup = tokio::time::timeout_at(deadline, async {
        let key = &input.review_key;
        let reservation = input
            .deps
            .independent_control_store
            .reserve_usage_request_wait(0)
            .await
            .map_err(|_| (503, "review_kiro_usage_unavailable"))?;
        let routes = if let Some(policy) = &input.pool_policy {
            let selected = super::review_pool::select(key, policy, &input.deps).await
                .map_err(|kind| (503, kind))?;
            attempt.model.clone_from(&selected.summary.selected_model);
            attempt.summary = Some(Box::new(selected.summary));
            if selected.routes.is_empty() {
                return Err((503, "review_pool_no_eligible_model"));
            }
            selected.routes
        } else {
            let report = input.deps.route_store.resolve_kiro_route_candidates(key).await
                .map_err(|_| (503, "review_kiro_route_lookup_failed"))?;
            let mut routes = report.routes;
            attempt.model = Some(kiro_decision::MODEL.into());
            super::kiro_dispatch::normalize_kiro_limits(&mut routes);
            let had_candidates = !routes.is_empty() || report.timing.credit_skipped_count != 0;
            routes.retain(|route| route.has_review_credit()
                && super::route_selection::credit_available(route, &input.deps.kiro_request_scheduler));
            if routes.is_empty() && had_candidates {
                return Err((503, "review_kiro_no_funded_account"));
            }
            routes.retain(|r| super::kiro_capabilities::model_available(r, kiro_decision::MODEL) != Some(false));
            if routes.is_empty() && had_candidates {
                return Err((503, "review_kiro_classifier_cooldown"));
            }
            routes
        };
        let first = routes.first().ok_or((503, "review_kiro_no_route"))?;
        let multipliers =
            parse_kiro_billable_model_multipliers_json(&first.billable_model_multipliers_json)
                .map_err(|_| (503, "review_kiro_pricing_invalid"))?;
        let (route, account_permit) = select_kiro_route_with_account_permit(
            &input.deps.kiro_request_scheduler,
            &routes,
            &HashSet::new(),
            &input.deps.kiro_latency_ranker,
            None,
            None,
            KiroSelectionPolicy {
                low_load: true,
                rpm: super::kiro_dispatch::dispatch_rpm(
                    &input.deps.rpm_limiter,
                    input.pool_policy.is_none(),
                ),
                session_counts: None,
                session: None,
            },
        )
        .await
        .map_err(|_| (503, "review_kiro_account_unavailable"))?;
        Ok((
            routes,
            route,
            account_permit,
            reservation,
            multipliers,
        ))
    })
    .await;

    let (
        routes,
        route,
        _account_permit,
        reservation,
        multipliers,
    ) = match setup.unwrap_or(Err((504, "review_kiro_timeout"))) {
        Ok(result) => result,
        Err((status, class)) => {
            attempt.status_code = status;
            attempt.error_class = Some(class);
            attempt.latency_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
            return KiroReviewOutcome::Failed(attempt);
        },
    };
    let key = &input.review_key;
    if !input.global_admitted {
        let admission =
            tokio::time::timeout_at(deadline, input.deps.global_request_limiter.admit())
                .await
                .unwrap_or_else(|_| {
                    Err(crate::global_request_limiter::AdmissionRejection::unavailable())
                });
        if let Err(rejection) = admission {
            return KiroReviewOutcome::AdmissionFailed(rejection);
        }
    }
    attempt.global_admitted = true;

    let mut usage = DecisionUsage::default();
    let meta = ProviderUsageMetadata::synthetic_request("POST", "/internal/kiro-review")
        .with_request_activity(input.deps.request_activity.clone(), &key.key_id);
    let pool = kiro_decision::pool::DecisionPool {
        rpm: input.deps.rpm_limiter.clone(),
        routes,
        scheduler: input.deps.kiro_request_scheduler.clone(),
        ranker: input.deps.kiro_latency_ranker.clone(),
        account_attempt_limit: input.account_attempt_limit,
    };
    let Some(model) = attempt.model.clone() else {
        return KiroReviewOutcome::Failed(attempt);
    };
    let client =
        DecisionClient::new(&route, input.deps.route_store.as_ref(), &meta).with_pool(&pool);
    let client = if let Some(policy) = &input.pool_policy {
        client.with_review_model(&model, policy, &input.deps.rpm_limiter)
    } else {
        client.with_native_transport()
    };
    let decision = match tokio::time::timeout_at(
        deadline,
        client.decide(&input.policy, &input.evidence, &mut usage),
    )
    .await
    {
        Ok(value) => value,
        Err(_) => Err(DecisionError::Timeout),
    };
    // The outer budget can expire before call_attempt finishes its own
    // accounting. Only the transport trace proves a physical send.
    for call in &mut usage.attempts {
        call.protocol_attempts.annotate_review_failure(call.upstream_error_class, call.cooldown_ms);
        if call.upstream_called.is_none() {
            call.upstream_called = Some(call.protocol_attempts.last_account().is_some());
        }
    }
    attempt.latency_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
    attempt.status_code = match &decision {
        Ok(_) => 200,
        Err(DecisionError::Timeout) => 504,
        Err(_) => 502,
    };
    attempt.error_class = match &decision {
        Ok(_) => None,
        Err(DecisionError::Timeout) => Some("review_kiro_timeout"),
        Err(DecisionError::InvalidDecision) => Some("review_kiro_invalid_decision"),
        Err(DecisionError::Refused) => Some("review_kiro_refused"),
        Err(DecisionError::Truncated) => Some("review_kiro_truncated"),
        Err(DecisionError::UnexpectedTool) => Some("review_kiro_unexpected_tool"),
        Err(DecisionError::Upstream) => Some("review_kiro_upstream_error"),
    };
    attempt.protocol_attempts = super::upstream_protocol::Trace::combine(
        usage.attempts.iter().map(|item| &item.protocol_attempts),
    );
    attempt.account_name = attempt.protocol_attempts.last_account();
    let pool_trace = || {
        if input.pool_policy.is_some() {
            Some(attempt.pool_trace())
        } else {
            input.prior_pool.clone()
        }
    };
    let mut meta = meta;
    let mut diagnostics = json!({
        "harness": llm_access_core::client_instructions::HarnessReport::internal(),
        "special_request_type": input.kind.special_request_type(),
        "request_owner_id": input.receipts.as_ref().map(|r|r.owner.as_str()),
        "review_attempted": true,
        "review_completed": decision.is_ok(),
        "review_latency_ms": attempt.latency_ms,
        "review_failure_kind": attempt.error_class,
        "review_id":input.review_id,
        "source_key_id": input.source_key_id,
        "review_key_id": key.key_id,
        "review_opencode_attempt": input.opencode_attempt,
        "review_pool": pool_trace(),
        "review_model": model,
        "review_sample": input.sample,
        "review_kiro_attempts": usage.attempts,
        "review_kiro_routing": usage.routing,
    });
    if let Ok(value) = &decision {
        if let (Some(fields), Some(details)) =
            (diagnostics.as_object_mut(), input.policy.decision_diagnostics(value).as_object())
        {
            fields.extend(details.clone());
        }
    }
    meta.routing_diagnostics_json = Some(diagnostics.to_string());
    let mut event = UsageEvent {
        usage_missing: false,
        credit_usage_missing: false,
        error_class: attempt.error_class.map(str::to_string),
        ..kiro_usage_event_from_meta(
            key,
            None,
            "/internal/kiro-review",
            Some(model.clone()),
            StatusCode::from_u16(attempt.status_code).unwrap_or(StatusCode::BAD_GATEWAY),
            &meta,
        )
    };
    let accounted = kiro_decision::accounting::add_record_usage(
        &mut event,
        key,
        &multipliers,
        &usage.attempts.iter().collect::<Vec<_>>(),
    );
    if accounted.is_err() {
        return KiroReviewOutcome::AccountingFailed;
    }
    // The request-level account is the last physical attempt, matching the
    // normal chain convention. The embedded account deltas above retain all
    // attempted accounts without charging this final account a second time.
    if let Some(last) = usage
        .attempts
        .iter()
        .rev()
        .find(|attempt| attempt.upstream_called != Some(false))
    {
        event.account_name = Some(last.account_name.clone());
        event.account_group_id_at_event = last.account_group_id_at_event.clone();
        event.route_strategy_at_event = Some(last.route_strategy_at_event);
    }
    attempt.usage_event_id = Some(event.event_id.clone());
    if input
        .deps
        .independent_control_store
        .apply_usage_rollup_reserved(event, reservation)
        .await
        .is_err()
    {
        return KiroReviewOutcome::AccountingFailed;
    }
    if let (Some(book), Some(id)) = (&input.receipts, &attempt.usage_event_id) {
        book.add_kiro(id, input.kind.special_request_type(), &attempt);
    }
    for call in &usage.attempts {
        if let Some(id) = &attempt.usage_event_id {
            call.protocol_attempts.attach_usage(
                id,
                Some(&call.account_name),
                Some(call.status_code),
            );
        }
    }
    match decision {
        Ok(mut value) => {
            let route = super::structured_review::ReviewRoute {
                model,
                usage_event_id: attempt.usage_event_id.clone().unwrap_or_default(),
                pool: if input.pool_policy.is_some() { Some(attempt.pool_trace()) } else { input.prior_pool },
            };
            input.policy.set_route(&mut value, route);
            KiroReviewOutcome::Success(value)
        },
        Err(_) => KiroReviewOutcome::Failed(attempt),
    }
}
