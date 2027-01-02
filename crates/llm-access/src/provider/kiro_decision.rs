//! Native Kiro decision execution shared by policy adapters.
//!
//! The caller admits the initial account and keeps its permit alive. An
//! optional authorized pool supplies bounded account failover. The client never
//! enters public routing recursively, applies a business policy, or persists a
//! new public request. Store `DecisionUsage` in the parent request before
//! awaiting `decide` so cancellation cannot discard a possibly billable
//! attempt.
use std::{borrow::Cow, time::Duration};

use futures_util::StreamExt;
use llm_access_core::store::{ProviderKiroRoute, ProviderRouteStore};
use llm_access_kiro::{
    token,
    wire::{Event, TokenUsage},
};
use serde::Serialize;
use serde_json::json;

use super::{kiro_dispatch::call_kiro_classifier_once, ProviderUsageMetadata};

pub(super) mod accounting;
pub(super) mod pool;

pub(super) const MODEL: &str = "permission-classifier";
pub(super) const MAX_ATTEMPTS: usize = 3;
const CALL_TIMEOUT: Duration = Duration::from_secs(6);
const MAX_RESPONSE_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum DecisionError {
    Upstream,
    InvalidDecision,
    UnexpectedTool,
    Timeout,
    Truncated,
    Refused,
}

impl DecisionError {
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Truncated => "truncated",
            Self::Refused => "refused",
            Self::Upstream | Self::InvalidDecision | Self::UnexpectedTool => "error",
        }
    }
}

pub(super) trait DecisionPolicy {
    type Decision;
    fn instructions(&self) -> Cow<'_, str>;
    fn output_instruction(&self) -> &str;
    fn parse(&self, text: &str) -> Result<Self::Decision, DecisionError>;
    fn outcome(&self, decision: &Self::Decision) -> &'static str;
}

// Reuse every existing strict JSON review policy without duplicating its
// prompt, schema, or validation. Account admission remains the caller's job.
impl<P: super::structured_review::StructuredReviewPolicy> DecisionPolicy for P {
    type Decision = P::Decision;
    fn instructions(&self) -> Cow<'_, str> {
        Cow::Owned(super::structured_review::structured_instructions(self))
    }
    fn output_instruction(&self) -> &str {
        "Return only the required JSON object."
    }
    fn parse(&self, text: &str) -> Result<Self::Decision, DecisionError> {
        super::structured_review::parse_structured_decision(self, text)
            .map_err(|_| DecisionError::InvalidDecision)
    }
    fn outcome(&self, _: &Self::Decision) -> &'static str {
        "completed"
    }
}

#[derive(Debug, Default, Clone)]
pub(super) struct DecisionUsage {
    pub attempts: Vec<AttemptUsage>,
    pub routing: pool::RoutingUsage,
}
#[derive(Debug, Clone, Serialize)]
pub(super) struct AttemptUsage {
    pub attempt: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<super::kiro_capabilities::pool_catalog::Trace>,
    pub account_name: String,
    pub account_group_id_at_event: Option<String>,
    pub route_strategy_at_event: llm_access_core::provider::RouteStrategy,
    pub account_attempt: usize,
    pub account_request_attempt: usize,
    pub next_action: Option<&'static str>,
    pub cooldown_ms: Option<u64>,
    #[serde(skip)]
    pub route_failure: Option<super::kiro_error::KiroRouteFailureKind>,
    pub runtime_failure_class: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_error_class: Option<&'static str>,
    #[serde(skip)]
    pub retry_same_account: bool,
    pub retry_after_ms: Option<u64>,
    pub model: String,
    pub status_code: u16,
    pub latency_ms: u64,
    pub outcome: String,
    pub failure_kind: Option<DecisionError>,
    pub upstream_request_id: Option<String>,
    pub tokens: Option<TokenUsage>,
    pub credits: Option<f64>,
    pub token_source: &'static str,
    pub usage_complete: bool,
    pub upstream_called: Option<bool>,
    pub protocol_attempts: super::upstream_protocol::Trace,
}

/// Internal classifiers and metered general models have separate admission
/// and endpoint policies.
#[derive(Clone, Copy)]
pub(super) enum Target<'a> {
    Auxiliary(Option<&'a super::RpmLimiter>),
    Classifier(Option<&'a super::RpmLimiter>),
    Pool {
        model: &'a str,
        policy: &'a llm_access_core::store::kiro_review::Policy,
        rpm: &'a super::RpmLimiter,
    },
}

impl<'a> Target<'a> {
    pub(super) fn model(self) -> &'a str {
        match self {
            Self::Pool {
                model, ..
            } => model,
            _ => MODEL,
        }
    }

    pub(super) fn rpm(self) -> Option<&'a super::RpmLimiter> {
        match self {
            Self::Pool {
                rpm, ..
            } => Some(rpm),
            Self::Auxiliary(rpm) | Self::Classifier(rpm) => rpm,
        }
    }
}

pub(super) struct DecisionClient<'a> {
    route: &'a ProviderKiroRoute,
    route_store: &'a dyn ProviderRouteStore,
    seed: ProviderUsageMetadata,
    pool: Option<&'a pool::DecisionPool>,
    target: Target<'a>,
}

impl<'a> DecisionClient<'a> {
    pub(super) fn new(
        route: &'a ProviderKiroRoute,
        route_store: &'a dyn ProviderRouteStore,
        parent: &ProviderUsageMetadata,
    ) -> Self {
        let mut seed =
            ProviderUsageMetadata::synthetic_request("POST", "/generateAssistantResponse");
        seed.request_headers_json
            .clone_from(&parent.request_headers_json);
        seed.request_activity.clone_from(&parent.request_activity);
        seed.activity_key_id.clone_from(&parent.activity_key_id);
        if let Some(scheduler) = parent.kiro_level_retries.scheduler.get() {
            seed.kiro_level_retries.track_quota(scheduler);
        }
        Self {
            route,
            route_store,
            seed,
            pool: None,
            target: Target::Auxiliary(None),
        }
    }

    pub(super) fn with_pool(mut self, pool: &'a pool::DecisionPool) -> Self {
        let rpm = super::kiro_dispatch::dispatch_rpm(&pool.rpm, true);
        self.target = match self.target {
            Target::Auxiliary(_) => Target::Auxiliary(rpm),
            Target::Classifier(_) => Target::Classifier(rpm),
            target @ Target::Pool {
                ..
            } => target,
        };
        self.pool = Some(pool);
        self
    }

    /// Structured reviews require the native decision endpoint even when a
    /// general-model feature flag selects the Responses API.
    pub(super) fn with_native_transport(mut self) -> Self {
        self.target = Target::Classifier(self.target.rpm());
        self
    }

    pub(super) fn with_review_model(
        mut self,
        model: &'a str,
        policy: &'a llm_access_core::store::kiro_review::Policy,
        rpm: &'a super::RpmLimiter,
    ) -> Self {
        self.target = Target::Pool {
            model,
            policy,
            rpm,
        };
        self
    }

    pub(super) async fn decide<P: DecisionPolicy>(
        &self,
        policy: &P,
        input: &str,
        usage: &mut DecisionUsage,
    ) -> Result<P::Decision, DecisionError> {
        if let Some(pool) = self.pool {
            pool::decide(self, pool, policy, input, usage).await
        } else {
            call(self, policy, input, usage, 1, tokio::time::Instant::now() + CALL_TIMEOUT).await
        }
    }
}

struct Attempt<'a> {
    number: usize,
    account_number: usize,
    invocation_id: &'a str,
    deadline: tokio::time::Instant,
}

// IDE PLs/dQ: at most three attempts within the account's six-second deadline.
// Pool execution also uses the main model's typed runtime-error disposition;
// valid verdicts and deterministic protocol errors never trigger retries.
async fn call<P: DecisionPolicy>(
    client: &DecisionClient<'_>,
    policy: &P,
    input: &str,
    usage: &mut DecisionUsage,
    account_number: usize,
    deadline: tokio::time::Instant,
) -> Result<P::Decision, DecisionError> {
    let invocation_id = uuid::Uuid::new_v4().to_string();
    let mut number = 1;
    loop {
        let result = call_attempt(
            client,
            policy,
            input,
            Attempt {
                number,
                account_number,
                invocation_id: &invocation_id,
                deadline,
            },
            usage,
        )
        .await;
        let entry = usage.attempts.last_mut().expect("attempt recorded");
        // A pool model consumes the same rolling RPM as a normal call.
        // Rotate under a fresh lease instead of amplifying a transient error.
        if matches!(client.target, Target::Pool { .. }) || number >= MAX_ATTEMPTS
            || entry.failure_kind != Some(DecisionError::Upstream)
            || entry.upstream_called != Some(true)
            || !entry.retry_same_account
        {
            return result;
        }
        if client.target.rpm().is_some_and(|rpm| {
            rpm.snapshot(
                &super::kiro_dispatch::kiro_rpm_scope(&client.route.routing_identity),
                client.route.account_request_rpm_limit,
                std::time::Instant::now(),
            )
            .retry_after_ms
                > 0
        }) {
            // Preserve the original upstream failure. There is no point
            // sleeping for a retry this identity cannot currently admit.
            entry.retry_same_account = false;
            return result;
        }
        let delay = entry
            .retry_after_ms
            .map(Duration::from_millis)
            .unwrap_or_else(|| {
                let ms =
                    250.0 * 2.0f64.powi(number as i32 - 1) * (0.8 + rand::random::<f64>() * 0.4);
                Duration::from_millis(ms.round() as u64)
            });
        // Never shorten the upstream's requested delay to fit our deadline.
        if delay >= deadline.saturating_duration_since(tokio::time::Instant::now()) {
            return result;
        }
        entry.next_action = Some("same_account_retry");
        tokio::time::sleep(delay).await;
        number += 1;
    }
}

async fn call_attempt<P: DecisionPolicy>(
    client: &DecisionClient<'_>,
    policy: &P,
    input: &str,
    attempt: Attempt<'_>,
    usage: &mut DecisionUsage,
) -> Result<P::Decision, DecisionError> {
    let instructions = policy.instructions();
    let output = policy.output_instruction();
    let conversation_id = attempt.invocation_id;
    let prompt = format!("{input}\n\n{output}");
    // Same text counter used by count_all_tokens for the three actual messages.
    // This model has no calibrated cache coefficient; never invent cache hits.
    let estimated_input = token::count_tokens(&instructions)
        .saturating_add(token::count_tokens("Understood."))
        .saturating_add(token::count_tokens(&prompt));
    let body = llm_access_kiro::canonical::Conversation::decision(
        client.target.model(),
        conversation_id,
        instructions.into_owned(),
        prompt,
    );
    let mut call_meta = client.seed.clone();
    call_meta.protocol_trace = Default::default();
    call_meta.kiro_classifier_request = true;
    if let Some(pool) = client.pool {
        call_meta.kiro_level_retries.track_quota(&pool.scheduler);
    }
    // Record an in-flight call before awaiting it. Cancellation retains unknown
    // usage instead of silently dropping a possibly billable request.
    let index = usage.attempts.len();
    usage.attempts.push(AttemptUsage {
        attempt: index + 1,
        catalog: matches!(client.target, Target::Pool { .. }).then(|| super::kiro_capabilities::pool_catalog::Trace::start(client.route, client.target.model())),
        account_name: client.route.account_name.clone(),
        account_group_id_at_event: client.route.account_group_id_at_event.clone(),
        route_strategy_at_event: client.route.route_strategy_at_event,
        account_attempt: attempt.account_number,
        account_request_attempt: attempt.number,
        next_action: None,
        cooldown_ms: None,
        route_failure: None,
        runtime_failure_class: None,
        upstream_error_class: None,
        retry_same_account: false,
        retry_after_ms: None,
        model: client.target.model().into(),
        status_code: 499,
        latency_ms: 0,
        outcome: "interrupted".into(),
        failure_kind: None,
        upstream_request_id: None,
        tokens: None,
        credits: None,
        token_source: "missing",
        usage_complete: false,
        upstream_called: None,
        protocol_attempts: call_meta.protocol_trace.clone(),
    });
    let started = std::time::Instant::now();
    let entry = &mut usage.attempts[index];
    let mut failure = None;
    let result = tokio::time::timeout_at(attempt.deadline, async {
        let (protocol, mut response) = call_kiro_classifier_once(
            client.route,
            client.route_store,
            body,
            &mut call_meta,
            attempt.invocation_id,
            attempt.number,
            client.target,
        )
        .await
        .map_err(|failure| {
            entry.status_code = failure.status.as_u16();
            if matches!(failure.kind, super::kiro_error::KiroRouteFailureKind::LocalRpmLimited(_)) {
                entry.upstream_error_class = Some("review_account_rpm");
            }
            if let super::kiro_error::KiroRouteFailureKind::Suspended(outcome) = failure.kind {
                entry.upstream_error_class = Some("kiro_account_suspended");
                entry.next_action = Some(outcome.action());
                entry.route_failure = Some(super::kiro_error::KiroRouteFailureKind::Fatal);
            } else {
                entry.route_failure = Some(failure.kind);
            }
            entry.retry_same_account = failure.status.is_server_error();
            DecisionError::Upstream
        })?;
        entry.upstream_called = Some(true);
        entry.status_code = response.status().as_u16();
        entry.upstream_request_id = response
            .headers()
            .get("x-amzn-requestid")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        if !response.status().is_success() {
            let status = response.status();
            let headers = response.headers().clone();
            if status == axum::http::StatusCode::PAYMENT_REQUIRED {
                entry.upstream_error_class = Some("kiro_quota_exhausted");
            }
            // Preserve terminal status and retry headers even when the error
            // body is interrupted. A failed 413 body must not trigger failover.
            entry.route_failure = Some(pool::classify_failure(
                status,
                &headers,
                "",
                client.route.rate_limit_cooldown_seconds,
            ));
            entry.retry_same_account =
                status == axum::http::StatusCode::REQUEST_TIMEOUT || status.is_server_error();
            entry.retry_after_ms = super::errors::kiro_retry_after_hint_duration(&headers, "")
                .map(|delay| delay.as_millis() as u64);
            // Error bodies can carry the modeled retry delay. Bound the read,
            // and never persist raw provider error bodies or request content.
            let mut chunks = response.bytes_stream();
            let mut bytes = Vec::new();
            while let Some(chunk) = chunks.next().await {
                let chunk = chunk.map_err(|_| DecisionError::Upstream)?;
                if bytes.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
                    break;
                }
                bytes.extend_from_slice(&chunk);
            }
            if super::kiro_suspension::detected(status, &bytes) {
                entry.route_failure = Some(super::kiro_error::KiroRouteFailureKind::Fatal);
                entry.retry_same_account = false;
                entry.upstream_error_class = Some("kiro_account_suspended");
                let outcome = super::kiro_suspension::disable(client.route, client.route_store, None).await;
                entry.next_action = Some(outcome.action());
                return Err(DecisionError::Upstream);
            }
            entry.route_failure = Some(pool::classify_failure(
                status,
                &headers,
                &String::from_utf8_lossy(&bytes),
                client.route.rate_limit_cooldown_seconds,
            ));
            if status == axum::http::StatusCode::BAD_REQUEST
                && super::errors::transient_invalid_model_cooldown(&String::from_utf8_lossy(&bytes))
                    .is_some()
            {
                // This account cannot serve the internal model. Try another
                // eligible account without cooling its ordinary Kiro traffic.
                entry.route_failure = Some(super::kiro_error::KiroRouteFailureKind::RetryNext);
                let cooldown = super::kiro_capabilities::reject_model(client.route, client.target.model());
                entry.cooldown_ms = Some(cooldown.as_millis() as u64);
                super::claude_access::observe_rejection(client.route, client.route_store, client.target.model()).await;
                entry.upstream_error_class = Some(if matches!(client.target, Target::Pool { .. }) { "review_model_unavailable" } else { "classifier_model_unavailable" });
            }
            entry.retry_after_ms = super::errors::kiro_retry_after_hint_duration(
                &headers,
                &String::from_utf8_lossy(&bytes),
            )
            .map(|delay| delay.as_millis() as u64);
            return Err(DecisionError::Upstream);
        }
        entry.token_source = "local_estimate";
        entry.tokens = Some(TokenUsage {
            uncached_input_tokens: estimated_input,
            ..TokenUsage::default()
        });
        let mut observer = response.extensions_mut().remove::<super::upstream_protocol::ModelObserver>();
        let mut stream = response.bytes_stream();
        let mut decoder = llm_access_kiro::inference::Decoder::new(protocol);
        let mut text = String::new();
        let mut count = 0usize;
        let mut terminal = false;
        loop {
            let chunk = stream.next().await.transpose().map_err(|_| DecisionError::Upstream)?;
            let events = match &chunk {
                Some(bytes) => {
                    count = count.saturating_add(bytes.len());
                    if count > MAX_RESPONSE_BYTES {
                        return Err(DecisionError::Truncated);
                    }
                    decoder.push(bytes).map_err(|_| DecisionError::Upstream)?
                },
                None => decoder.finish().map_err(|_| DecisionError::Truncated)?,
            };
            if let Some(observer) = &mut observer {
                observer.observe(&decoder, &events);
            }
            for event in events {
                if let Some(runtime) =
                    llm_access_kiro::anthropic::stream::KiroRuntimeFailure::from_event(&event)
                {
                    let disposition =
                        super::kiro_error_disposition::kiro_error_disposition(&runtime);
                    entry.runtime_failure_class = Some(runtime.class.as_str());
                    entry.retry_same_account = disposition.permits_same_account_retry();
                    entry.retry_after_ms = runtime.retry_after_milliseconds;
                    entry.route_failure = Some(
                        match disposition
                            .fallback_cooldown(client.route.rate_limit_cooldown_seconds)
                        {
                            Some(cooldown) => {
                                super::kiro_error::KiroRouteFailureKind::RetryNextWithCooldown {
                                    cooldown,
                                }
                            },
                            None => super::kiro_error::KiroRouteFailureKind::Fatal,
                        },
                    );
                }
                match event {
                    Event::AssistantResponse(response) => {
                        text.push_str(&response.content);
                        if entry.token_source == "local_estimate" && !text.is_empty() {
                            entry.tokens.as_mut().expect("local estimate").output_tokens =
                                token::estimate_output_tokens(&[
                                    json!({"type":"text", "text":text}),
                                ]) as u64;
                        }
                    },
                    Event::Metadata(metadata) => {
                        if metadata.refusal().is_some() && failure != Some(DecisionError::Refused) {
                            if let Some(scheduler)=call_meta.kiro_level_retries.scheduler.get().cloned().filter(|s| s.refusals.enabled) {
                                failure=Some(DecisionError::Refused);
                                entry.cooldown_ms=Some(3_600_000);
                                super::kiro_policy::protection::observe(&scheduler.refusals,&mut call_meta,
                                    client.route,client.target.model(),&metadata,false,None).await;
                            }
                        }
                        if let Some(mut tokens) =
                            metadata.token_usage.filter(|usage| usage.observed())
                        {
                            if tokens.uncached_input_tokens == 0
                                && tokens.cache_read_input_tokens == 0
                                && tokens.cache_write_input_tokens == 0
                            {
                                tokens.uncached_input_tokens = tokens.total_input_tokens();
                            }
                            entry.token_source = "upstream";
                            entry.tokens = Some(tokens);
                        }
                        terminal |= metadata.stop_reason.is_some();
                        if metadata.refusal().is_some()
                            || metadata
                                .stop_details
                                .as_ref()
                                .is_some_and(|details| details.responses_refusal.is_some())
                        {
                            failure = Some(DecisionError::Refused);
                        }
                        if metadata
                            .stop_reason
                            .as_deref()
                            .is_some_and(|reason| !matches!(reason, "END_TURN" | "end_turn"))
                        {
                            failure.get_or_insert(DecisionError::Truncated);
                        }
                    },
                    Event::Metering(metering) => {
                        entry.credits = metering
                            .credit_usage()
                            .filter(|value| value.is_finite() && *value >= 0.0);
                        terminal = true;
                    },
                    Event::RuntimeError {
                        ..
                    }
                    | Event::Exception {
                        ..
                    }
                    | Event::Error {
                        ..
                    } => {
                        failure.get_or_insert(DecisionError::Upstream);
                    },
                    Event::PendingTool {
                        ..
                    }
                    | Event::ToolUse(_)
                    | Event::ToolResult(_) => {
                        failure = Some(DecisionError::UnexpectedTool);
                    },
                    _ => {},
                }
            }
            if chunk.is_none() {
                break;
            }
        }
        entry.usage_complete = terminal;
        if !entry.usage_complete {
            return Err(DecisionError::Truncated);
        }
        policy.parse(&text)
    })
    .await
    .unwrap_or(Err(DecisionError::Timeout));
    // A later transport failure must not discard an observed refusal or other
    // terminal decision failure and turn it into account failover.
    if let Some(trace) = &mut entry.catalog {
        trace.finish(client.route);
    }
    let result = failure.map_or(result, Err);
    if result.is_ok() && client.target.model() == MODEL {
        super::kiro_capabilities::confirm_classifier(client.route, started);
    }
    if matches!(result, Err(DecisionError::Timeout)) {
        call_meta.protocol_trace.timed_out();
    }
    let sent = call_meta.upstream_request.method.is_some();
    entry.upstream_called = Some(sent);
    if !sent {
        entry.tokens = Some(TokenUsage::default());
        entry.credits = Some(0.0);
        entry.token_source = "not_sent";
        entry.usage_complete = true;
    }
    entry.latency_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
    entry.failure_kind = result.as_ref().err().copied();
    if entry.status_code == 499 && entry.failure_kind == Some(DecisionError::Timeout) {
        entry.status_code = 504;
    }
    entry.outcome = match &result {
        Ok(decision) => policy.outcome(decision),
        Err(error) => error.reason(),
    }
    .to_owned();
    result
}
