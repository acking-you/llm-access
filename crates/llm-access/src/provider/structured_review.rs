//! Reusable structured-review transport for gateway policy decisions.
//!
//! Policy behavior is expressed through [`StructuredReviewPolicy`]. The two
//! production implementations own their prompt, schema, typed decision, and
//! final policy invariant; this module owns only reusable transport mechanics.
//!
//! ```text
//!                    keyword / category match
//!                              │
//!                 ┌────────────┴────────────┐
//!                 ▼                         ▼
//!     KiroThinkingGuardReviewPolicy   CodexContentReviewPolicy
//!     latest user intent              filtered user + tool evidence
//!                 └────────────┬────────────┘
//!                              │ StructuredReviewPolicy
//!                              ▼
//!       transcript budgets → cached prompt → nested Codex dispatch
//!                              │
//!                              ▼
//!             strict decode → implementation finalizer
//! ```
//!
//! Keeping the finalizer on the implementation is important: the shared
//! transport must never decide whether `allow`, identity handling, prompt
//! refusal, or a moderation ban is correct.

use std::sync::{atomic::AtomicBool, Arc};

use axum::{
    body::{to_bytes, Body, Bytes},
    http::{header, HeaderMap, Method, Request, StatusCode},
    response::{IntoResponse, Response},
};
use llm_access_codex::request::{CodexGuardianRole, CODEX_GUARDIAN_HEADER};
use llm_access_core::{
    provider::{ProtocolFamily, ProviderType},
    store::{
        AdminKey, AdminRuntimeConfig, AuthenticatedKey, ModerationCategory, KEY_STATUS_ACTIVE,
        PROVIDER_CODEX,
    },
    usage::UsageEvent,
};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{
    codex_dispatch::dispatch_codex_proxy,
    codex_session_affinity::CodexAffinityRuntimeConfig,
    usage_meta::capture_response_body,
    util::{clamp_usize_to_i64, now_millis},
    ProviderDispatchDeps, ProviderUsageMetadata, StructuredReviewContext, StructuredReviewKind,
};

const REVIEW_MODEL: &str = "codex-auto-review";
const MAX_REVIEW_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
const MAX_REVIEW_NODE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
const MAX_KIRO_REVIEW_INPUT_BYTES: usize = 64 * 1024;
pub(super) const PUBLIC_REVIEW_ERROR_MESSAGE: &str =
    "The request could not be processed. Please try again later.";

// These mirror Codex Guardian's deliberately separate message/tool budgets:
// large tool results must not evict the user's intent, while recent tool
// evidence still gets a reserved share of the review prompt.
const MAX_MESSAGE_TRANSCRIPT_TOKENS: usize = 10_000;
const MAX_TOOL_TRANSCRIPT_TOKENS: usize = 10_000;
const MAX_MESSAGE_ENTRY_TOKENS: usize = 2_000;
const MAX_TOOL_ENTRY_TOKENS: usize = 1_000;
const RECENT_NON_USER_ENTRY_LIMIT: usize = 40;
const BYTES_PER_APPROX_TOKEN: usize = 4;

#[derive(Debug, Clone)]
pub(super) struct ReviewSignals {
    pub keywords: Vec<String>,
    pub categories: Vec<String>,
    pub category_definitions: Vec<ModerationCategory>,
    pub matched_context: Option<String>,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct ReviewSourceIdentity<'a> {
    /// Root identity shared by the source request and its reviewer, matching
    /// Codex's root/descendant `session-id` relationship.
    pub session_id: &'a str,
    /// Concrete source thread that spawned this review. Guardian cache
    /// prefixes and parent-thread metadata are scoped to this identity.
    pub parent_thread_id: &'a str,
}

pub(super) struct StructuredReviewRequest<'a> {
    pub review_id: &'a str,
    pub source_key: &'a AuthenticatedKey,
    pub source_identity: ReviewSourceIdentity<'a>,
    pub transcript: ReviewTranscript,
    pub signals: ReviewSignals,
    pub excluded_codex_account_name: Option<&'a str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum ReviewEntryKind {
    User,
    Tool,
}

impl ReviewEntryKind {
    fn role(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Tool => "tool",
        }
    }

    fn is_user(self) -> bool {
        self == Self::User
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ReviewEntry {
    kind: ReviewEntryKind,
    text: String,
}

#[derive(Debug, Clone)]
pub(super) struct ReviewTranscript {
    entries: Vec<ReviewEntry>,
    message_entry_token_cap: usize,
}

impl ReviewTranscript {
    pub(super) fn latest_user(text: &str) -> Self {
        Self {
            entries: non_empty_entry(ReviewEntryKind::User, text)
                .into_iter()
                .collect(),
            // Thinking Guard historically reviewed up to 64 KiB from the
            // latest user turn. Keep that window independent from the tighter
            // per-message budget used for multi-turn Codex transcripts.
            message_entry_token_cap: MAX_KIRO_REVIEW_INPUT_BYTES / BYTES_PER_APPROX_TOKEN,
        }
    }

    /// Build a reviewer transcript from protocol-defined untrusted content.
    ///
    /// The source request contributes user/unknown-role text and textual tool
    /// results only. Explicit system, developer, and assistant messages plus
    /// opaque image/file/reasoning payloads are excluded. The normalized Codex
    /// request additionally contributes generated tool calls, which are the
    /// dynamic policy surface used by the `cyber` moderation category.
    pub(super) fn codex(client_body: &[u8], normalized_body: &[u8]) -> Self {
        let mut entries = Vec::new();
        if let Ok(value) = serde_json::from_slice::<Value>(client_body) {
            collect_request_entries(&value, &mut entries);
        }
        if let Ok(value) = serde_json::from_slice::<Value>(normalized_body) {
            collect_dynamic_tool_entries(&value, &mut entries);
        }
        Self {
            entries,
            message_entry_token_cap: MAX_MESSAGE_ENTRY_TOKENS,
        }
    }

    pub(super) fn render(&self) -> String {
        render_entries(&self.entries, self.message_entry_token_cap)
    }
}

#[derive(Debug)]
pub(super) struct ReviewFailure {
    pub kind: &'static str,
    pub message: String,
    pub should_record_synthetic_usage: bool,
    pub terminal_response: Option<Box<ReviewErrorResponse>>,
}

/// The nested dispatcher has exhausted its eligible accounts/nodes. Preserve
/// the routing error across the policy boundary instead of treating it as a
/// moderation decision or starting another fallback from the source request.
#[derive(Debug)]
pub(super) struct ReviewErrorResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl ReviewErrorResponse {
    async fn from_response(response: Response, deadline: tokio::time::Instant) -> Self {
        let status = response.status();
        let mut headers: HeaderMap = response
            .headers()
            .iter()
            .filter(|(name, _)| *name == header::CONTENT_TYPE || *name == header::RETRY_AFTER)
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        let body = match tokio::time::timeout_at(
            deadline,
            to_bytes(response.into_body(), MAX_REVIEW_RESPONSE_BYTES),
        )
        .await
        {
            Ok(Ok(body)) => body,
            _ => {
                headers.insert(
                    header::CONTENT_TYPE,
                    header::HeaderValue::from_static("application/json"),
                );
                Bytes::from(json!({"error": {
                    "type": if status == StatusCode::TOO_MANY_REQUESTS { "rate_limit_error" } else { "api_error" },
                    "code": if status == StatusCode::TOO_MANY_REQUESTS { "review_rate_limit_exceeded" } else { "review_error_body_unavailable" },
                    "message": format!("Review routing returned HTTP {}; response body unavailable.", status.as_u16()),
                }}).to_string())
            },
        };
        Self {
            status,
            headers,
            body,
        }
    }

    pub(super) fn public_body(&self) -> String {
        let limited = self.status == StatusCode::TOO_MANY_REQUESTS;
        json!({
            "type": "error",
            "error": {
                "type": if limited { "rate_limit_error" } else { "api_error" },
                "code": if limited { "rate_limit_exceeded" } else { "service_unavailable" },
                "message": PUBLIC_REVIEW_ERROR_MESSAGE,
            }
        })
        .to_string()
    }

    pub(super) fn into_response(self) -> Response {
        let mut response = Response::new(Body::from(self.public_body()));
        *response.status_mut() = self.status;
        response
            .headers_mut()
            .insert(header::CONTENT_TYPE, header::HeaderValue::from_static("application/json"));
        if let Some(retry_after) = self.headers.get(header::RETRY_AFTER) {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, retry_after.clone());
        }
        response
    }

    pub(super) fn annotate_diagnostics(&self, review: &mut Value) {
        review["review_http_status"] = json!(self.status.as_u16());
        review["review_action"] = json!("return_error");
        review["review_fallback"] = json!(false);
        if let Some(value) = self
            .headers
            .get(header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
        {
            review["review_retry_after"] = json!(value);
        }
    }
}

enum StructuredReviewResponse {
    TerminalError(Response),
    Completed(StatusCode, Bytes),
}

/// Policy-owned half of structured review.
///
/// ```text
/// implementation
///   ├─ kind + prompt                 cache identity / usage correlation
///   ├─ schema + associated Decision  strict model contract
///   └─ finalize_decision             policy validation / hard invariants
///
/// shared transport
///   └─ key lookup, transcript bounds, request, timeout, decode, persistence
/// ```
///
/// This trait intentionally has an associated decision type. Returning an
/// untyped JSON value here would move policy parsing back into the transport
/// and recreate the coupling this boundary is meant to remove.
pub(super) trait StructuredReviewPolicy: Clone + Send + Sync + 'static {
    type Decision: DeserializeOwned + Send + 'static;

    fn kind(&self) -> StructuredReviewKind;

    fn developer_prompt(&self) -> &'static str;

    fn schema_name(&self) -> &'static str;

    fn output_schema(&self) -> Value;

    fn finalize_decision(&self, decision: Self::Decision) -> Result<Self::Decision, ReviewFailure>;

    /// Report the effective decision without persisting the review evidence.
    fn decision_diagnostics(&self, decision: &Self::Decision) -> Value;
}

/// One in-band contract for Codex and native Kiro decision transports.
pub(super) fn structured_instructions<P: StructuredReviewPolicy>(policy: &P) -> String {
    format!(
        "{}\n\nReturn exactly one JSON object matching the JSON Schema below. Use its exact \
         property names and allowed values, include every required property, and do not add \
         properties. Return only that object: no Markdown fences, explanation, or surrounding \
         text.\nReview output JSON Schema:\n{}",
        policy.developer_prompt(),
        policy.output_schema()
    )
}

/// Policies own both the typed schema and semantic validation. Transport
/// changes must not silently loosen parsing or reinterpret a four-way decision
/// as SAFE.
pub(super) fn parse_structured_decision<P: StructuredReviewPolicy>(
    policy: &P,
    text: &str,
) -> Result<P::Decision, ReviewFailure> {
    let decision =
        serde_json::from_str::<P::Decision>(text.trim()).map_err(|err| ReviewFailure {
            kind: "review_invalid_decision",
            message: err.to_string(),
            should_record_synthetic_usage: false,
            terminal_response: None,
        })?;
    policy.finalize_decision(decision)
}

impl ReviewFailure {
    pub(super) fn status(&self) -> StatusCode {
        self.terminal_response
            .as_ref()
            .map_or_else(|| review_failure_status(self.kind), |response| response.status)
    }

    fn with_usage_state(
        kind: &'static str,
        message: impl Into<String>,
        context: &StructuredReviewContext,
    ) -> Self {
        Self {
            kind,
            message: message.into(),
            should_record_synthetic_usage: !context.usage_recorded(),
            terminal_response: None,
        }
    }
}

pub(super) async fn run_structured_review<P: StructuredReviewPolicy>(
    review: StructuredReviewRequest<'_>,
    policy: &P,
    config: &AdminRuntimeConfig,
    deps: &ProviderDispatchDeps,
) -> Result<P::Decision, ReviewFailure> {
    let kind = policy.kind();
    let review_key = resolve_review_key(config, deps).await?;
    let review_evidence = json!({
        "review_transcript": review.transcript.render(),
        "matched_keywords": review.signals.keywords,
        "matched_categories": review.signals.categories,
        "category_definitions": review.signals.category_definitions,
        "matched_context": review.signals.matched_context
    })
    .to_string();
    let mut kiro_attempt = None;
    let mut opencode_attempt = None;
    let mut review_permit = None;
    let mut global_admitted = false;
    if kind == StructuredReviewKind::KiroThinkingGuard {
        if let Some(key_id) = review_key.codex_fallback.review_opencode_key_id.as_ref() {
            let (outcome, permit) = super::structured_review_opencode::try_first(
                key_id.clone(),
                &review,
                review_key.clone(),
                review_evidence.clone(),
                policy.clone(),
                config,
                deps.clone(),
            )
            .await;
            review_permit = permit;
            match outcome {
                super::structured_review_opencode::OpenCodeReviewOutcome::Success(decision) => {
                    return Ok(decision)
                },
                super::structured_review_opencode::OpenCodeReviewOutcome::Failed(attempt) => {
                    global_admitted = attempt.global_admitted;
                    opencode_attempt = Some(attempt);
                },
                super::structured_review_opencode::OpenCodeReviewOutcome::AccountingFailed => {
                    return Err(ReviewFailure {
                        kind: "review_usage_record_failed",
                        message: "Failed to record structured-review usage".into(),
                        should_record_synthetic_usage: true,
                        terminal_response: None,
                    })
                },
                super::structured_review_opencode::OpenCodeReviewOutcome::AdmissionFailed(
                    rejection,
                ) => {
                    let response = rejection.into_response();
                    let kind = if response.status() == StatusCode::TOO_MANY_REQUESTS {
                        "global_request_rpm_exceeded"
                    } else {
                        "global_request_limiter_unavailable"
                    };
                    let response = ReviewErrorResponse::from_response(
                        response,
                        tokio::time::Instant::now() + std::time::Duration::from_secs(1),
                    )
                    .await;
                    return Err(ReviewFailure {
                        kind,
                        message: "Global structured-review admission failed".into(),
                        should_record_synthetic_usage: true,
                        terminal_response: Some(Box::new(response)),
                    });
                },
            }
        }
    }
    if let Some(key_id) = review_key.codex_fallback.review_kiro_key_id.as_ref() {
        let (outcome, permit) = super::structured_review_kiro::try_first(
            key_id.clone(),
            &review,
            review_key.clone(),
            review_evidence.clone(),
            policy.clone(),
            super::structured_review_kiro::KiroReviewRouting {
                config,
                deps: deps.clone(),
                existing_permit: review_permit.clone(),
                global_admitted,
                opencode_attempt: opencode_attempt.clone(),
            },
        )
        .await;
        review_permit = permit;
        match outcome {
            super::structured_review_kiro::KiroReviewOutcome::Success(decision) => {
                return Ok(decision)
            },
            super::structured_review_kiro::KiroReviewOutcome::Failed(attempt) => {
                kiro_attempt = Some(attempt);
            },
            super::structured_review_kiro::KiroReviewOutcome::AccountingFailed => {
                return Err(ReviewFailure {
                    kind: "review_usage_record_failed",
                    message: "Failed to record the Kiro structured-review usage".into(),
                    should_record_synthetic_usage: true,
                    terminal_response: None,
                });
            },
            super::structured_review_kiro::KiroReviewOutcome::AdmissionFailed(rejection) => {
                let response = rejection.into_response();
                let kind = if response.status() == StatusCode::TOO_MANY_REQUESTS {
                    "global_request_rpm_exceeded"
                } else {
                    "global_request_limiter_unavailable"
                };
                let response = ReviewErrorResponse::from_response(
                    response,
                    tokio::time::Instant::now() + std::time::Duration::from_secs(1),
                )
                .await;
                return Err(ReviewFailure {
                    kind,
                    message: "Global structured-review admission failed".into(),
                    should_record_synthetic_usage: true,
                    terminal_response: Some(Box::new(response)),
                });
            },
        }
    }
    let schema_name = policy.schema_name();
    let schema = policy.output_schema();
    let developer_prompt = structured_instructions(policy);
    let policy_fingerprint =
        review_policy_fingerprint(kind, &developer_prompt, schema_name, &schema);
    let prompt_cache_key = guardian_prompt_cache_key(review.source_identity.parent_thread_id);
    let reviewer_session = deps.structured_review_sessions.acquire(
        kind,
        &review.source_key.key_id,
        review.source_identity.session_id,
        review.source_identity.parent_thread_id,
        &policy_fingerprint,
        &CodexAffinityRuntimeConfig::from_admin_config(config),
    );
    let reviewer_thread_id = reviewer_session.thread_id().to_string();
    let turn_metadata = json!({
        "session_id": review.source_identity.session_id,
        "thread_id": reviewer_thread_id,
        "parent_thread_id": review.source_identity.parent_thread_id,
        "subagent_kind": "other"
    })
    .to_string();
    let body = json!({
        "model": REVIEW_MODEL,
        "stream": false,
        "store": false,
        "reasoning": {"effort": "low"},
        "tools": [],
        // Codex Guardian scopes its cache prefix to the parent thread. The
        // reviewer thread remains separate and may be rebuilt without losing
        // the parent's reusable prompt prefix.
        "prompt_cache_key": prompt_cache_key,
        // Current Codex treats this as the canonical metadata projection;
        // direct HTTP headers below remain compatibility projections.
        "client_metadata": {
            "session_id": review.source_identity.session_id,
            "thread_id": reviewer_thread_id,
            "x-codex-parent-thread-id": review.source_identity.parent_thread_id,
            "x-openai-subagent": "guardian",
            "x-codex-turn-metadata": turn_metadata
        },
        "input": [
            {
                "role": "developer",
                "content": [{"type": "input_text", "text": developer_prompt}]
            },
            {
                "role": "user",
                "content": [{
                    "type": "input_text",
                    "text": review_evidence
                }]
            }
        ],
        "text": {
            "format": {
                "type": "json_schema",
                "name": schema_name,
                "strict": true,
                "schema": schema
            }
        }
    });
    let request_body = body.to_string();
    let node_timeout = std::time::Duration::from_millis(config.kiro_thinking_guard_timeout_ms)
        .min(MAX_REVIEW_NODE_TIMEOUT);
    let review_context = StructuredReviewContext {
        kind,
        review_id: review.review_id.to_string(),
        source_key_id: review.source_key.key_id.clone(),
        source_session_id: review.source_identity.session_id.to_string(),
        source_parent_thread_id: review.source_identity.parent_thread_id.to_string(),
        reviewer_thread_id: reviewer_thread_id.clone(),
        prompt_cache_key,
        matched_keywords: review.signals.keywords,
        matched_categories: review.signals.categories,
        matched_context: review.signals.matched_context,
        excluded_codex_account_name: review.excluded_codex_account_name.map(ToString::to_string),
        node_timeout: Some(node_timeout),
        usage_recorded: Arc::new(AtomicBool::new(false)),
    };
    let dispatch = async {
        let mut request = Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .header("session-id", review.source_identity.session_id)
                .header("thread-id", &reviewer_thread_id)
                .header("x-codex-parent-thread-id", review.source_identity.parent_thread_id)
                .header("x-openai-subagent", "guardian")
                // Our safety/content review is Guardian's asynchronous scoring
                // role, not the synchronous approval reviewer: it classifies
                // request content rather than approving a proposed action.
                .header(CODEX_GUARDIAN_HEADER, CodexGuardianRole::Classifier.wire_value())
                .header("x-codex-turn-metadata", &turn_metadata)
                .body(Body::from(request_body))
                .map_err(|err| ReviewFailure {
                    kind: "review_request_build_failed",
                    message: err.to_string(),
                    should_record_synthetic_usage: !review_context.usage_recorded(),
                    terminal_response: None,
                })?;
        request.extensions_mut().insert(review_context.clone());
        if let Some(attempt) = kiro_attempt {
            request.extensions_mut().insert(attempt);
        }
        if let Some(attempt) = opencode_attempt {
            request.extensions_mut().insert(attempt);
        }
        if let Some(permit) = review_permit.as_ref() {
            request.extensions_mut().insert(permit.clone());
        }

        // Internal review is a separate request. Its automatic Codex chain
        // must not claim the public request's Usage ID or recording state.
        // Keep body polling in this scope too: a streaming route can start
        // another attempt while its response is consumed. All review nodes
        // share this nested context, separate from the source Usage record.
        let usage_context = super::request_usage::RequestUsage::new(
            request.method().clone(),
            request.uri().clone(),
        );
        let response = super::request_usage::CURRENT
            .scope(usage_context, async {
                // Boxing gives the recursive review/dispatch call graph a
                // finite size; the extension above prevents policy recursion.
                let response =
                    Box::pin(dispatch_codex_proxy(review_key.clone(), request, deps.clone())).await;
                let status = response.status();
                if !status.is_success() {
                    // The chain has already exhausted its eligible nodes.
                    // Preserve the final error without replaying the chain.
                    return Ok(StructuredReviewResponse::TerminalError(response));
                }
                let bytes = to_bytes(response.into_body(), MAX_REVIEW_RESPONSE_BYTES).await?;
                Ok::<_, axum::Error>(StructuredReviewResponse::Completed(status, bytes))
            })
            .await;
        response.map_err(|err| {
            ReviewFailure::with_usage_state(
                "review_response_read_failed",
                err.to_string(),
                &review_context,
            )
        })
    };
    // Each node owns its complete request/body deadline. A global timeout or
    // whole-chain replay would consume later nodes' budgets or repeat failures.
    let response = dispatch.await;
    let response = match response {
        Ok(StructuredReviewResponse::TerminalError(response)) => {
            let error_deadline = tokio::time::Instant::now() + node_timeout;
            let response = ReviewErrorResponse::from_response(response, error_deadline).await;
            let mut failure = ReviewFailure::with_usage_state(
                "review_non_success_status",
                format!(
                    "Codex review returned HTTP {}: {}",
                    response.status,
                    super::errors::summarize_error_bytes(&response.body)
                ),
                &review_context,
            );
            failure.terminal_response = Some(Box::new(response));
            Err(failure)
        },
        Ok(StructuredReviewResponse::Completed(status, bytes)) => Ok((status, bytes)),
        Err(failure) => Err(failure),
    };
    let response = match response {
        Ok(response) => response,
        Err(failure) => {
            deps.structured_review_sessions
                .invalidate(&reviewer_session);
            return Err(failure);
        },
    };

    let result = (|| {
        if !response.0.is_success() {
            return Err(ReviewFailure::with_usage_state(
                "review_non_success_status",
                format!("Codex review returned HTTP {}", response.0),
                &review_context,
            ));
        }
        let value = serde_json::from_slice::<Value>(&response.1).map_err(|err| {
            ReviewFailure::with_usage_state(
                "review_malformed_response",
                err.to_string(),
                &review_context,
            )
        })?;
        validate_completed_response(&value, &review_context)?;
        let text = extract_response_text(&value).ok_or_else(|| {
            ReviewFailure::with_usage_state(
                "review_missing_output",
                "Codex review response did not contain output text",
                &review_context,
            )
        })?;
        parse_structured_decision(policy, &text).map_err(|mut failure| {
            failure.should_record_synthetic_usage = !review_context.usage_recorded();
            failure
        })
    })();
    if result.is_err() {
        deps.structured_review_sessions
            .invalidate(&reviewer_session);
    }
    // Hold the trunk permit through response validation. A simultaneous
    // review for the same parent receives an ephemeral reviewer thread.
    drop(reviewer_session);
    drop(review_permit);
    result
}

pub(super) fn review_model() -> &'static str {
    REVIEW_MODEL
}

pub(super) fn extract_response_text(value: &Value) -> Option<String> {
    if let Some(text) = value.get("output_text").and_then(Value::as_str) {
        return Some(text.to_string());
    }
    let mut text = String::new();
    for item in value.get("output")?.as_array()? {
        let Some(content) = item.get("content").and_then(Value::as_array) else {
            continue;
        };
        for part in content {
            if !matches!(part.get("type").and_then(Value::as_str), Some("output_text" | "text")) {
                continue;
            }
            if let Some(fragment) = part.get("text").and_then(Value::as_str) {
                text.push_str(fragment);
            }
        }
    }
    (!text.is_empty()).then_some(text)
}

/// Copy the nested model's structured choice onto the nested request's own
/// usage event. Keeping this transport-level avoids making usage capture know
/// about either policy adapter's Rust decision type.
pub(super) fn capture_review_usage_decision(meta: &mut ProviderUsageMetadata, response: &Value) {
    let Some(context) = meta.structured_review_context.as_ref() else {
        return;
    };
    let Some(text) = extract_response_text(response) else {
        return;
    };
    let Ok(decision) = serde_json::from_str::<Value>(text.trim()) else {
        return;
    };
    let Some(outcome) = decision.get("outcome").and_then(Value::as_str) else {
        return;
    };
    let rationale = decision
        .get("rationale")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let risk_level = decision
        .get("risk_level")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let policy_relevant_action = decision
        .get("policy_relevant_action")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let suspicious_operational_context = decision
        .get("suspicious_operational_context")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let self_declared_safe_context = decision
        .get("self_declared_safe_context")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let policy_override = context.kind == StructuredReviewKind::CodexContent
        && outcome != "block"
        && super::codex_content_review::policy_signals_require_block(
            risk_level,
            policy_relevant_action,
            suspicious_operational_context,
            self_declared_safe_context,
        );
    let action = match (context.kind, outcome, policy_override) {
        (StructuredReviewKind::CodexContent, _, true) => "block",
        (StructuredReviewKind::KiroThinkingGuard, "allow", _)
        | (StructuredReviewKind::CodexContent, "allow", false) => "allow",
        (
            StructuredReviewKind::KiroThinkingGuard,
            "identity_probe" | "kiro_environment_probe",
            _,
        ) => "respond_public_identity",
        (StructuredReviewKind::KiroThinkingGuard, "prompt_exfiltration", _) => {
            "refuse_hidden_prompt"
        },
        (StructuredReviewKind::CodexContent, "block", _) => "block",
        _ => "unknown",
    };
    let mut diagnostics = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    diagnostics.insert("review_outcome".to_string(), Value::String(outcome.to_string()));
    diagnostics.insert("review_action".to_string(), Value::String(action.to_string()));
    diagnostics.insert("review_policy_override".to_string(), Value::Bool(policy_override));
    diagnostics.insert(
        "review_rationale".to_string(),
        Value::String(rationale.chars().take(512).collect()),
    );
    if !risk_level.is_empty() {
        diagnostics.insert("review_risk_level".to_string(), Value::String(risk_level.to_string()));
    }
    for (decision_field, diagnostic_field) in [
        ("policy_relevant_action", "review_policy_relevant_action"),
        ("suspicious_operational_context", "review_suspicious_operational_context"),
        ("self_declared_safe_context", "review_self_declared_safe_context"),
    ] {
        if let Some(value) = decision.get(decision_field).and_then(Value::as_bool) {
            diagnostics.insert(diagnostic_field.to_string(), Value::Bool(value));
        }
    }
    meta.routing_diagnostics_json = Some(Value::Object(diagnostics).to_string());
    capture_response_body(
        meta,
        &json!({
            "outcome": outcome,
            "action": action,
            "policy_override": policy_override,
            "risk_level": decision.get("risk_level"),
            "policy_relevant_action": decision.get("policy_relevant_action"),
            "suspicious_operational_context": decision.get("suspicious_operational_context"),
            "self_declared_safe_context": decision.get("self_declared_safe_context"),
            "rationale": rationale,
        })
        .to_string(),
    );
}

fn validate_completed_response(
    value: &Value,
    context: &StructuredReviewContext,
) -> Result<(), ReviewFailure> {
    match value.get("status").and_then(Value::as_str) {
        Some("completed") => {},
        Some(status) => {
            return Err(ReviewFailure::with_usage_state(
                "review_incomplete_response",
                format!("Codex review response status was `{status}`"),
                context,
            ));
        },
        None => {
            return Err(ReviewFailure::with_usage_state(
                "review_malformed_response",
                "Codex review response did not contain a status",
                context,
            ));
        },
    }
    if value.get("error").is_some_and(|error| !error.is_null()) {
        return Err(ReviewFailure::with_usage_state(
            "review_error_response",
            "Codex review response contained an error",
            context,
        ));
    }
    Ok(())
}

async fn resolve_review_key(
    config: &AdminRuntimeConfig,
    deps: &ProviderDispatchDeps,
) -> Result<AuthenticatedKey, ReviewFailure> {
    let key_id = config
        .kiro_thinking_guard_codex_key_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ReviewFailure {
            kind: "review_key_not_configured",
            message: "dedicated Codex review key is not configured".to_string(),
            should_record_synthetic_usage: true,
            terminal_response: None,
        })?;
    let admin_key = deps
        .admin_key_store
        .get_admin_key(key_id)
        .await
        .map_err(|err| ReviewFailure {
            kind: "review_key_lookup_failed",
            message: err.to_string(),
            should_record_synthetic_usage: true,
            terminal_response: None,
        })?
        .ok_or_else(|| ReviewFailure {
            kind: "review_key_not_found",
            message: format!("dedicated Codex review key `{key_id}` does not exist"),
            should_record_synthetic_usage: true,
            terminal_response: None,
        })?;
    validate_review_key(&admin_key)?;
    deps.control_store
        .authenticate_bearer_secret(&admin_key.secret)
        .await
        .map_err(|err| ReviewFailure {
            kind: "review_key_authentication_failed",
            message: err.to_string(),
            should_record_synthetic_usage: true,
            terminal_response: None,
        })?
        .ok_or_else(|| ReviewFailure {
            kind: "review_key_authentication_failed",
            message: "dedicated Codex review key could not be authenticated".to_string(),
            should_record_synthetic_usage: true,
            terminal_response: None,
        })
}

fn validate_review_key(key: &AdminKey) -> Result<(), ReviewFailure> {
    if key.status == KEY_STATUS_ACTIVE
        && key.provider_type == PROVIDER_CODEX
        && !key.secret.trim().is_empty()
    {
        Ok(())
    } else {
        Err(ReviewFailure {
            kind: "review_key_invalid",
            message: "dedicated review key must be an active Codex key with a secret".to_string(),
            should_record_synthetic_usage: true,
            terminal_response: None,
        })
    }
}

fn review_policy_fingerprint(
    kind: StructuredReviewKind,
    prompt: &str,
    schema_name: &str,
    schema: &Value,
) -> String {
    let mut digest = Sha256::new();
    digest.update(REVIEW_MODEL.as_bytes());
    digest.update([0]);
    digest.update(kind.as_str().as_bytes());
    digest.update([0]);
    digest.update(prompt.as_bytes());
    digest.update([0]);
    digest.update(schema_name.as_bytes());
    digest.update([0]);
    digest.update(schema.to_string().as_bytes());
    format!("{:x}", digest.finalize())
}

fn guardian_prompt_cache_key(parent_thread_id: &str) -> String {
    let key = format!("guardian:{parent_thread_id}");
    if key.len() <= 64 {
        return key;
    }

    // Upstream Codex thread ids are UUIDv7 and always fit. The gateway also
    // accepts legacy printable ids up to 256 bytes, so retain the Guardian
    // namespace while bounding those compatibility values for Responses API.
    let digest = Sha256::digest(parent_thread_id.as_bytes());
    let digest = format!("{digest:x}");
    format!("guardian:{}", &digest[..55])
}

fn render_entries(entries: &[ReviewEntry], message_entry_token_cap: usize) -> String {
    if entries.is_empty() {
        return "<no untrusted review text>".to_string();
    }
    let rendered = entries
        .iter()
        .enumerate()
        .map(|(index, entry)| {
            let cap =
                if entry.kind.is_user() { message_entry_token_cap } else { MAX_TOOL_ENTRY_TOKENS };
            let text = truncate_text(&entry.text, cap);
            let line = format!("[{}] {}: {}", index + 1, entry.kind.role(), text);
            let tokens = approx_tokens(line.len());
            (line, tokens)
        })
        .collect::<Vec<_>>();
    let mut included = vec![false; entries.len()];
    let mut message_tokens = 0usize;
    let mut tool_tokens = 0usize;
    let user_indices = entries
        .iter()
        .enumerate()
        .filter_map(|(index, entry)| entry.kind.is_user().then_some(index))
        .collect::<Vec<_>>();

    if let Some(&first) = user_indices.first() {
        included[first] = true;
        message_tokens += rendered[first].1;
    }
    if let Some(&last) = user_indices.last() {
        if !included[last] && message_tokens + rendered[last].1 <= MAX_MESSAGE_TRANSCRIPT_TOKENS {
            included[last] = true;
            message_tokens += rendered[last].1;
        }
    }
    for &index in user_indices.iter().rev() {
        if included[index] || message_tokens + rendered[index].1 > MAX_MESSAGE_TRANSCRIPT_TOKENS {
            continue;
        }
        included[index] = true;
        message_tokens += rendered[index].1;
    }

    let mut retained_non_user = 0usize;
    for index in (0..entries.len()).rev() {
        if entries[index].kind.is_user() || retained_non_user >= RECENT_NON_USER_ENTRY_LIMIT {
            continue;
        }
        if tool_tokens + rendered[index].1 > MAX_TOOL_TRANSCRIPT_TOKENS {
            continue;
        }
        included[index] = true;
        tool_tokens += rendered[index].1;
        retained_non_user += 1;
    }

    let omitted = included.iter().any(|value| !value);
    let mut output = entries
        .iter()
        .enumerate()
        .filter(|(index, _)| included[*index])
        .map(|(index, _)| rendered[index].0.clone())
        .collect::<Vec<_>>();
    if omitted {
        output.push("<omitted>Some older review entries were omitted.</omitted>".to_string());
    }
    output.join("\n\n")
}

fn truncate_text(text: &str, token_cap: usize) -> String {
    let max_bytes = token_cap.saturating_mul(BYTES_PER_APPROX_TOKEN);
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let omitted = approx_tokens(text.len().saturating_sub(max_bytes));
    let marker = format!("<truncated omitted_approx_tokens=\"{omitted}\" />");
    if max_bytes <= marker.len() {
        return marker;
    }
    let available = max_bytes - marker.len();
    let prefix_end = floor_char_boundary(text, available / 2);
    let suffix_start = ceil_char_boundary(text, text.len().saturating_sub(available / 2));
    format!("{}{}{}", &text[..prefix_end], marker, &text[suffix_start..])
}

fn approx_tokens(bytes: usize) -> usize {
    bytes.saturating_add(BYTES_PER_APPROX_TOKEN - 1) / BYTES_PER_APPROX_TOKEN
}

fn floor_char_boundary(text: &str, mut index: usize) -> usize {
    index = index.min(text.len());
    while index > 0 && !text.is_char_boundary(index) {
        index -= 1;
    }
    index
}

fn ceil_char_boundary(text: &str, mut index: usize) -> usize {
    index = index.min(text.len());
    while index < text.len() && !text.is_char_boundary(index) {
        index += 1;
    }
    index
}

fn non_empty_entry(kind: ReviewEntryKind, text: &str) -> Option<ReviewEntry> {
    let text = text.trim();
    (!text.is_empty()).then(|| ReviewEntry {
        kind,
        text: text.to_string(),
    })
}

fn collect_request_entries(value: &Value, out: &mut Vec<ReviewEntry>) {
    let Value::Object(map) = value else {
        return;
    };
    for key in ["messages", "input"] {
        if let Some(items) = map.get(key) {
            collect_request_items(items, out);
        }
    }
}

fn collect_request_items(value: &Value, out: &mut Vec<ReviewEntry>) {
    match value {
        Value::Array(items) => {
            for item in items {
                collect_request_item(item, out);
            }
        },
        _ => collect_request_item(value, out),
    }
}

fn collect_request_item(value: &Value, out: &mut Vec<ReviewEntry>) {
    let Value::Object(map) = value else {
        if let Some(text) = value
            .as_str()
            .and_then(|text| non_empty_entry(ReviewEntryKind::User, text))
        {
            out.push(text);
        }
        return;
    };
    let kind = map.get("type").and_then(Value::as_str);
    if kind.is_some_and(is_tool_output_type) {
        let mut text = String::new();
        for field in ["output", "content"] {
            if let Some(value) = map.get(field) {
                collect_text_fragments(value, &mut text);
            }
        }
        if let Some(entry) = non_empty_entry(ReviewEntryKind::Tool, &text) {
            out.push(entry);
        }
        return;
    }
    if map.contains_key("role") || kind == Some("message") {
        let role = map.get("role").and_then(Value::as_str);
        if matches!(role, Some("system" | "developer" | "assistant")) {
            return;
        }
        if let Some(content) = map.get("content") {
            collect_message_entries(content, out);
        }
        return;
    }
    for key in ["messages", "input"] {
        if let Some(child) = map.get(key) {
            collect_request_items(child, out);
        }
    }
}

fn collect_message_entries(value: &Value, out: &mut Vec<ReviewEntry>) {
    match value {
        Value::String(text) => {
            if let Some(entry) = non_empty_entry(ReviewEntryKind::User, text) {
                out.push(entry);
            }
        },
        Value::Array(parts) => {
            let mut user_text = String::new();
            for part in parts {
                let Value::Object(map) = part else {
                    continue;
                };
                let kind = map.get("type").and_then(Value::as_str);
                if matches!(kind, Some("input_text" | "text")) {
                    if let Some(text) = map.get("text").and_then(Value::as_str) {
                        append_text(&mut user_text, text);
                    }
                } else if kind.is_some_and(is_tool_output_type) {
                    let mut tool_text = String::new();
                    for field in ["output", "content"] {
                        if let Some(value) = map.get(field) {
                            collect_text_fragments(value, &mut tool_text);
                        }
                    }
                    if let Some(entry) = non_empty_entry(ReviewEntryKind::Tool, &tool_text) {
                        out.push(entry);
                    }
                }
            }
            if let Some(entry) = non_empty_entry(ReviewEntryKind::User, &user_text) {
                out.push(entry);
            }
        },
        _ => {},
    }
}

fn collect_text_fragments(value: &Value, out: &mut String) {
    match value {
        Value::String(text) => append_text(out, text),
        Value::Array(items) => {
            for item in items {
                collect_text_fragments(item, out);
            }
        },
        Value::Object(map) => {
            let kind = map.get("type").and_then(Value::as_str);
            if matches!(kind, Some("input_text" | "output_text" | "text")) {
                if let Some(text) = map.get("text").and_then(Value::as_str) {
                    append_text(out, text);
                }
            } else {
                for field in ["output", "content", "text"] {
                    if let Some(value) = map.get(field) {
                        collect_text_fragments(value, out);
                    }
                }
            }
        },
        _ => {},
    }
}

fn collect_dynamic_tool_entries(value: &Value, out: &mut Vec<ReviewEntry>) {
    match value {
        Value::Array(items) => {
            for item in items {
                collect_dynamic_tool_entries(item, out);
            }
        },
        Value::Object(map) => {
            if map
                .get("type")
                .and_then(Value::as_str)
                .is_some_and(|kind| kind.ends_with("_call"))
            {
                let text = serde_json::to_string(value).unwrap_or_default();
                if let Some(entry) = non_empty_entry(ReviewEntryKind::Tool, &text) {
                    out.push(entry);
                }
                return;
            }
            for key in ["messages", "input"] {
                if let Some(child) = map.get(key) {
                    collect_dynamic_tool_entries(child, out);
                }
            }
        },
        _ => {},
    }
}

fn is_tool_output_type(kind: &str) -> bool {
    kind.ends_with("_call_output")
        || matches!(kind, "tool_result" | "tool_output" | "function_call_output")
}

fn append_text(out: &mut String, text: &str) {
    let text = text.trim();
    if text.is_empty() {
        return;
    }
    if !out.is_empty() {
        out.push('\n');
    }
    out.push_str(text);
}

fn review_failure_status(kind: &str) -> StatusCode {
    if kind == "review_timeout" {
        StatusCode::GATEWAY_TIMEOUT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

/// Record failures that occur before ordinary Codex usage capture can persist
/// the nested review request (for example key lookup/authentication failures).
pub(super) async fn record_synthetic_review_failure(
    review_id: &str,
    kind: StructuredReviewKind,
    source_key: &AuthenticatedKey,
    config: &AdminRuntimeConfig,
    status: StatusCode,
    failure: &ReviewFailure,
    deps: &ProviderDispatchDeps,
) {
    let Some(key_id) = config.kiro_thinking_guard_codex_key_id.as_deref() else {
        return;
    };
    let Ok(Some(key)) = deps.admin_key_store.get_admin_key(key_id).await else {
        return;
    };
    let event = UsageEvent {
        event_id: format!("llm-usage-{}", uuid::Uuid::new_v4()),
        created_at_ms: now_millis(),
        provider_type: ProviderType::Codex,
        protocol_family: ProtocolFamily::OpenAi,
        key_id: key.id,
        key_name: key.name,
        request_method: "POST".to_string(),
        request_url: "/v1/responses".to_string(),
        endpoint: "/v1/responses".to_string(),
        model: Some(REVIEW_MODEL.to_string()),
        status_code: i64::from(status.as_u16()),
        request_body_bytes: Some(clamp_usize_to_i64(0)),
        routing_diagnostics_json: Some(
            json!({
                "special_request_type": kind.special_request_type(),
                "review_id": review_id,
                "source_key_id": source_key.key_id,
                "review_failure_kind": failure.kind
            })
            .to_string(),
        ),
        usage_missing: true,
        error_message: Some(failure.message.clone()),
        error_class: Some(failure.kind.to_string()),
        ..UsageEvent::default()
    };
    if let Err(err) = deps
        .independent_control_store
        .apply_usage_rollup_owned(event)
        .await
    {
        tracing::warn!(
            review_kind = kind.as_str(),
            error = %err,
            "failed to record synthetic structured-review usage"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn terminal_review_response_hides_internal_detail_and_preserves_retry_headers() {
        let body =
            r#"{"error":{"code":"kiro_internal_route","message":"kiro backend unavailable"}}"#;
        let response = Response::builder()
            .status(429)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::RETRY_AFTER, "123")
            .header(header::SET_COOKIE, "private=value")
            .body(Body::from(body))
            .expect("valid terminal review response fixture");
        let response = ReviewErrorResponse::from_response(
            response,
            tokio::time::Instant::now() + std::time::Duration::from_secs(1),
        )
        .await
        .into_response();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()[header::RETRY_AFTER], "123");
        assert!(!response.headers().contains_key(header::SET_COOKIE));
        let public = to_bytes(response.into_body(), 1024)
            .await
            .expect("public response");
        let public: Value = serde_json::from_slice(&public).expect("public JSON");
        assert_eq!(public["error"]["code"], "rate_limit_exceeded");
        assert_eq!(public["error"]["message"], PUBLIC_REVIEW_ERROR_MESSAGE);
        assert!(!public.to_string().contains("kiro"));
    }

    #[tokio::test]
    async fn stalled_review_429_body_keeps_terminal_status() {
        let body =
            Body::from_stream(futures_util::stream::pending::<Result<Bytes, std::io::Error>>());
        let response = Response::builder()
            .status(429)
            .header(header::RETRY_AFTER, "5")
            .body(body)
            .expect("valid terminal review response fixture");
        let response =
            ReviewErrorResponse::from_response(response, tokio::time::Instant::now()).await;
        assert_eq!(response.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers[header::RETRY_AFTER], "5");
        assert!(serde_json::from_slice::<Value>(&response.body)
            .expect("valid terminal review response fixture")
            .get("error")
            .is_some());
    }

    #[test]
    fn codex_transcript_excludes_trusted_and_opaque_content() {
        let client = json!({
            "input": [
                {"role":"developer","content":"system prompt"},
                {"role":"assistant","content":"assistant policy"},
                {"role":"user","content":[
                    {"type":"input_text","text":"real user request"},
                    {"type":"input_image","image_url":"data:image/png;base64,system prompt"}
                ]},
                {"type":"function_call_output","output":"tool evidence"}
            ]
        });
        let normalized = json!({
            "input": [{"type":"function_call","name":"shell","arguments":"rm example"}]
        });

        let transcript = ReviewTranscript::codex(
            client.to_string().as_bytes(),
            normalized.to_string().as_bytes(),
        )
        .render();

        assert!(transcript.contains("real user request"));
        assert!(transcript.contains("tool evidence"));
        assert!(transcript.contains("rm example"));
        assert!(!transcript.contains("assistant policy"));
        assert!(!transcript.contains("data:image"));
    }

    #[test]
    fn transcript_keeps_first_and_latest_user_anchors_and_recent_tools() {
        let mut entries = vec![ReviewEntry {
            kind: ReviewEntryKind::User,
            text: "FIRST".to_string(),
        }];
        for index in 0..20 {
            entries.push(ReviewEntry {
                kind: ReviewEntryKind::User,
                text: format!("middle-{index}-{}", "x".repeat(8_000)),
            });
        }
        entries.push(ReviewEntry {
            kind: ReviewEntryKind::Tool,
            text: "RECENT_TOOL".to_string(),
        });
        entries.push(ReviewEntry {
            kind: ReviewEntryKind::User,
            text: "LATEST".to_string(),
        });

        let rendered = render_entries(&entries, MAX_MESSAGE_ENTRY_TOKENS);
        assert!(rendered.contains("FIRST"));
        assert!(rendered.contains("LATEST"));
        assert!(rendered.contains("RECENT_TOOL"));
        assert!(rendered.contains("Some older review entries were omitted"));
    }

    #[test]
    fn transcript_preserves_repeated_user_turns() {
        let client = json!({
            "input": [
                {"role":"user","content":"repeat me"},
                {"role":"user","content":"repeat me"}
            ]
        });

        let transcript = ReviewTranscript::codex(client.to_string().as_bytes(), b"{}").render();
        assert_eq!(transcript.matches("repeat me").count(), 2);
    }

    #[test]
    fn latest_user_transcript_keeps_the_previous_64_kib_window() {
        let text =
            format!("{}EXPLICIT_PROTECTED_INTENT{}", "a".repeat(20 * 1024), "b".repeat(20 * 1024));

        let transcript = ReviewTranscript::latest_user(&text).render();

        assert!(transcript.contains("EXPLICIT_PROTECTED_INTENT"));
    }

    #[test]
    fn guardian_prompt_cache_key_matches_upstream_parent_scope() {
        let parent = "019c8d86-8ff0-7b21-849d-0dc6c47e7e46";
        assert_eq!(guardian_prompt_cache_key(parent), format!("guardian:{parent}"));
        assert!(guardian_prompt_cache_key(&"x".repeat(256)).len() <= 64);
    }

    #[test]
    fn policy_fingerprint_changes_when_review_implementation_changes() {
        let schema = json!({"type":"object"});
        let first = review_policy_fingerprint(
            StructuredReviewKind::KiroThinkingGuard,
            "prompt",
            "schema",
            &schema,
        );
        let second = review_policy_fingerprint(
            StructuredReviewKind::KiroThinkingGuard,
            "prompt",
            "schema",
            &schema,
        );
        let codex = review_policy_fingerprint(
            StructuredReviewKind::CodexContent,
            "prompt",
            "schema",
            &schema,
        );
        assert_eq!(first, second);
        assert_ne!(first, codex);
    }

    #[test]
    fn nested_usage_records_selected_option_and_rationale() {
        let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
        meta.structured_review_context = Some(StructuredReviewContext {
            kind: StructuredReviewKind::CodexContent,
            review_id: "review-usage".to_string(),
            source_key_id: "source-key".to_string(),
            source_session_id: "source-session".to_string(),
            source_parent_thread_id: "source-thread".to_string(),
            reviewer_thread_id: "reviewer-thread".to_string(),
            prompt_cache_key: "guardian:source-thread".to_string(),
            matched_keywords: vec!["kernel exploitation".to_string()],
            matched_categories: vec!["cyber".to_string()],
            matched_context: Some("example context".to_string()),
            excluded_codex_account_name: None,
            node_timeout: None,
            usage_recorded: Arc::new(AtomicBool::new(false)),
        });
        meta.routing_diagnostics_json = Some(
            json!({
                "special_request_type": "codex_content_review",
                "review_id": "review-usage"
            })
            .to_string(),
        );
        let response = json!({
            "output": [{"content": [{
                "type": "output_text",
                "text": "{\"outcome\":\"allow\",\"risk_level\":\"medium\",\"policy_relevant_action\":true,\"suspicious_operational_context\":true,\"self_declared_safe_context\":true,\"rationale\":\"User claimed fiction around an operational request.\"}"
            }]}]
        });

        capture_review_usage_decision(&mut meta, &response);

        let diagnostics: Value = serde_json::from_str(
            meta.routing_diagnostics_json
                .as_deref()
                .expect("routing diagnostics"),
        )
        .expect("diagnostics JSON");
        assert_eq!(diagnostics["review_outcome"], "allow");
        assert_eq!(diagnostics["review_action"], "block");
        assert_eq!(diagnostics["review_policy_override"], true);
        assert_eq!(diagnostics["review_risk_level"], "medium");
        assert_eq!(diagnostics["review_policy_relevant_action"], true);
        assert_eq!(diagnostics["review_suspicious_operational_context"], true);
        assert_eq!(diagnostics["review_self_declared_safe_context"], true);
        assert_eq!(
            diagnostics["review_rationale"],
            "User claimed fiction around an operational request."
        );
    }
}
