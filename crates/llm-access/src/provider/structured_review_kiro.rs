//! Optional native Kiro decision node for a dedicated structured-review key.

use std::{collections::HashSet, sync::Arc, time::Duration};

use axum::http::StatusCode;
use llm_access_core::{
    provider::{ProtocolFamily, ProviderType},
    store::{AdminRuntimeConfig, AuthenticatedKey, KEY_STATUS_ACTIVE, PROVIDER_KIRO},
    usage::UsageEvent,
};
use serde::Serialize;
use serde_json::json;

use super::{
    kiro_decision::{self, DecisionClient, DecisionError, DecisionUsage},
    kiro_model::parse_kiro_billable_model_multipliers_json,
    kiro_usage::kiro_usage_event_from_meta,
    limiter::try_acquire_key_permit,
    route_selection::{select_kiro_route_with_account_permit, KiroSelectionPolicy},
    structured_review::{review_model, StructuredReviewPolicy, StructuredReviewRequest},
    util::now_millis,
    LimitPermit, ProviderDispatchDeps, ProviderUsageMetadata, StructuredReviewKind,
};

/// An already admitted internal review, carried through its entire fallback.
#[derive(Clone)]
pub(super) struct ReviewKeyPermit(pub Arc<LimitPermit>);

#[derive(Debug, Clone, Serialize)]
pub(super) struct KiroReviewAttempt {
    pub provider_type: &'static str,
    pub key_id: String,
    pub model: &'static str,
    pub status_code: u16,
    pub error_class: Option<&'static str>,
    pub usage_event_id: Option<String>,
    pub latency_ms: u64,
    pub global_admitted: bool,
}

pub(super) enum KiroReviewOutcome<D> {
    Success(D),
    Failed(KiroReviewAttempt),
    AccountingFailed,
    AdmissionFailed(crate::global_request_limiter::AdmissionRejection),
}

struct ReviewInput<P> {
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
}

pub(super) struct KiroReviewRouting<'a> {
    pub config: &'a AdminRuntimeConfig,
    pub deps: ProviderDispatchDeps,
    pub existing_permit: Option<ReviewKeyPermit>,
    pub global_admitted: bool,
    pub opencode_attempt: Option<super::structured_review_opencode::OpenCodeReviewAttempt>,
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
    } = routing;
    let kind = policy.kind();
    let timeout =
        Duration::from_millis(config.kiro_thinking_guard_timeout_ms).min(Duration::from_secs(10));
    let account_attempt_limit = usize::try_from(config.account_failure_retry_limit)
        .unwrap_or(usize::MAX)
        .max(1);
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
                        model: kiro_decision::MODEL,
                        status_code: 429,
                        error_class: Some("review_key_limit"),
                        usage_event_id: None,
                        latency_ms: 0,
                        global_admitted,
                    }),
                    None,
                )
            },
        }
    };
    let input = ReviewInput {
        key_id,
        review_id: review.review_id.to_string(),
        source_key_id: review.source_key.key_id.clone(),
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
    };
    let outcome = match tokio::spawn(run(input)).await {
        Ok(outcome) => outcome,
        Err(_) => KiroReviewOutcome::Failed(KiroReviewAttempt {
            provider_type: "kiro",
            key_id: fallback_key_id,
            model: kiro_decision::MODEL,
            status_code: 503,
            error_class: Some("review_kiro_task_failed"),
            usage_event_id: None,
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
        model: kiro_decision::MODEL,
        status_code: 503,
        error_class: Some("review_kiro_unavailable"),
        usage_event_id: None,
        latency_ms: 0,
        global_admitted: input.global_admitted,
    };

    let setup = tokio::time::timeout_at(deadline, async {
        let admin = input
            .deps
            .admin_key_store
            .get_admin_key(&input.key_id)
            .await
            .map_err(|_| (503, "review_kiro_key_lookup_failed"))?
            .ok_or((503, "review_kiro_key_missing"))?;
        if admin.provider_type != PROVIDER_KIRO
            || admin.status != KEY_STATUS_ACTIVE
            || admin.public_visible
            || admin.moderation_enabled
            || admin.kiro_thinking_guard_enabled
            || admin.kiro_claude_auto_approve_enabled
        {
            return Err((503, "review_kiro_key_invalid"));
        }
        let key = input
            .deps
            .independent_control_store
            .authenticate_bearer_secret(&admin.secret)
            .await
            .map_err(|_| (503, "review_kiro_authentication_failed"))?
            .ok_or((503, "review_kiro_authentication_failed"))?;
        if key.key_id != input.key_id
            || key.provider_type != PROVIDER_KIRO
            || key.status != KEY_STATUS_ACTIVE
            || key.kiro_thinking_guard_enabled
            || key.kiro_claude_auto_approve_enabled
        {
            return Err((503, "review_kiro_key_invalid"));
        }
        if key.remaining_billable() <= 0 {
            return Err((403, "review_kiro_quota_exhausted"));
        }
        if input.review_key.remaining_billable() <= 0 {
            return Err((403, "review_key_quota_exhausted"));
        }
        let reservation = input
            .deps
            .independent_control_store
            .reserve_usage_request_wait(0)
            .await
            .map_err(|_| (503, "review_kiro_usage_unavailable"))?;
        let review_reservation = input
            .deps
            .independent_control_store
            .reserve_usage_request_wait(0)
            .await
            .map_err(|_| (503, "review_kiro_usage_unavailable"))?;
        let routes = input
            .deps
            .route_store
            .resolve_kiro_route_candidates(&key)
            .await
            .map_err(|_| (503, "review_kiro_route_lookup_failed"))?
            .routes;
        let first = routes.first().ok_or((503, "review_kiro_no_route"))?;
        let multipliers =
            parse_kiro_billable_model_multipliers_json(&first.billable_model_multipliers_json)
                .map_err(|_| (503, "review_kiro_pricing_invalid"))?;
        let key_permit = try_acquire_key_permit(
            &input.deps.request_limiter,
            &key,
            first.request_max_concurrency,
            first.request_min_start_interval_ms,
        )
        .map_err(|_| (429, "review_kiro_key_limit"))?;
        let (route, account_permit) = select_kiro_route_with_account_permit(
            &input.deps.kiro_request_scheduler,
            &routes,
            &HashSet::new(),
            &input.deps.kiro_latency_ranker,
            None,
            None,
            KiroSelectionPolicy {
                low_load: true,
                rpm: None,
                session_counts: None,
            },
        )
        .await
        .map_err(|_| (503, "review_kiro_account_unavailable"))?;
        Ok((
            key,
            routes,
            route,
            key_permit,
            account_permit,
            reservation,
            review_reservation,
            multipliers,
        ))
    })
    .await;

    let (
        key,
        routes,
        route,
        _key_permit,
        _account_permit,
        reservation,
        review_reservation,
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

    // A structured review is an independent internal request. Keep the
    // shared admission fail-closed and carry its slot into the old chain if
    // the native node needs to fall back.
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
        routes,
        scheduler: input.deps.kiro_request_scheduler.clone(),
        ranker: input.deps.kiro_latency_ranker.clone(),
        account_attempt_limit: input.account_attempt_limit,
    };
    let client = DecisionClient::new(&route, input.deps.route_store.as_ref(), &meta)
        .with_pool(&pool)
        .with_native_transport();
    let decision = match tokio::time::timeout_at(
        deadline,
        client.decide(&input.policy, &input.evidence, &mut usage),
    )
    .await
    {
        Ok(value) => value,
        Err(_) => Err(DecisionError::Timeout),
    };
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
    let mut meta = meta;
    meta.routing_diagnostics_json = Some(
        json!({
            "special_request_type": input.kind.special_request_type(),
            "review_id": input.review_id,
            "source_key_id": input.source_key_id,
            "review_key_id": input.review_key.key_id,
            "review_opencode_attempt": input.opencode_attempt,
            "review_kiro_attempts": usage.attempts,
            "review_kiro_routing": usage.routing,
        })
        .to_string(),
    );
    let mut event = UsageEvent {
        usage_missing: false,
        credit_usage_missing: false,
        error_class: attempt.error_class.map(str::to_string),
        ..kiro_usage_event_from_meta(
            &key,
            None,
            "/internal/kiro-review",
            Some(kiro_decision::MODEL.to_string()),
            StatusCode::from_u16(attempt.status_code).unwrap_or(StatusCode::BAD_GATEWAY),
            &meta,
        )
    };
    let accounted = kiro_decision::accounting::add_record_usage(
        &mut event,
        &key,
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
    match decision {
        Ok(value) => {
            // This request record belongs to the review key; its actual model
            // usage is recorded only once, on the dedicated Kiro key above.
            let mut diagnostics = json!({
                "special_request_type": input.kind.special_request_type(),
                "review_id": input.review_id,
                "source_key_id": input.source_key_id,
                "review_kiro_attempt": attempt,
                "review_opencode_attempt": input.opencode_attempt,
                "usage_accounted_on_kiro_key": true,
                "billing_scope": "request",
            });
            if let (Some(target), Some(policy)) =
                (diagnostics.as_object_mut(), input.policy.decision_diagnostics(&value).as_object())
            {
                target.extend(policy.clone());
            }
            let review_event = UsageEvent {
                event_id: format!("llm-usage-{}", uuid::Uuid::new_v4()),
                created_at_ms: now_millis(),
                provider_type: ProviderType::Codex,
                protocol_family: ProtocolFamily::OpenAi,
                key_id: input.review_key.key_id.clone(),
                key_name: input.review_key.key_name.clone(),
                request_method: "POST".into(),
                request_url: "/v1/responses".into(),
                endpoint: "/v1/responses".into(),
                model: Some(review_model().into()),
                mapped_model: Some(kiro_decision::MODEL.into()),
                status_code: 200,
                usage_missing: false,
                credit_usage_missing: false,
                routing_diagnostics_json: Some(diagnostics.to_string()),
                ..UsageEvent::default()
            };
            if input
                .deps
                .independent_control_store
                .apply_usage_rollup_reserved(review_event, review_reservation)
                .await
                .is_err()
            {
                return KiroReviewOutcome::AccountingFailed;
            }
            KiroReviewOutcome::Success(value)
        },
        Err(_) => KiroReviewOutcome::Failed(attempt),
    }
}
