//! Synchronous, fail-closed structured reviews for Kiro content and policy
//! decisions. Each policy owns its prompt, schema and final decision. The
//! transport uses the same admission, accounting and scheduling rules as native
//! Kiro requests.


use axum::{
    body::Body,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use llm_access_core::{
    moderation::recent,
    provider::{ProtocolFamily, ProviderType},
    store::{
        AdminRuntimeConfig, AuthenticatedKey, ModerationCategory, KEY_STATUS_ACTIVE, PROVIDER_KIRO,
    },
    usage::UsageEvent,
};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};

use super::{
    util::{clamp_usize_to_i64, now_millis},
    ProviderDispatchDeps, StructuredReviewKind,
};

#[derive(Debug, Default)]
pub(super) struct ReviewRoute {
    pub model: String,
    pub usage_event_id: String,
    pub pool: Option<Value>,
}

const REVIEW_MODEL: &str = super::kiro_decision::MODEL;
const MAX_KIRO_REVIEW_INPUT_BYTES: usize = 64 * 1024;
pub(super) const PUBLIC_REVIEW_ERROR_MESSAGE: &str =
    "The request could not be processed. Please try again later.";

// These mirror Kiro Guardian's deliberately separate message/tool budgets:
// large tool results must not evict the user's intent, while recent tool
// evidence still gets a reserved share of the review prompt.
const MAX_MESSAGE_TRANSCRIPT_TOKENS: usize = 10_000;
const MAX_TOOL_TRANSCRIPT_TOKENS: usize = 5_000;
const MAX_MESSAGE_ENTRY_TOKENS: usize = 2_000;
const MAX_TOOL_ENTRY_TOKENS: usize = 1_000;
const RECENT_NON_USER_ENTRY_LIMIT: usize = 4;
const RECENT_GENERATED_CALL_LIMIT: usize = 2;
const BYTES_PER_APPROX_TOKEN: usize = 4;

#[derive(Debug, Clone)]
pub(super) struct ReviewSignals {
    pub keywords: Vec<String>,
    pub categories: Vec<String>,
    pub category_definitions: Vec<ModerationCategory>,
    pub matched_context: Option<String>,
}


pub(super) struct StructuredReviewRequest<'a> {
    pub review_id: &'a str,
    pub source_key_id: &'a str,
    pub transcript: String,
    pub signals: ReviewSignals,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum ReviewEntryKind {
    User,
    PriorSummary,
    SummaryRequest,
    ClientNote,
    QuotedTranscript,
    Tool,
    GeneratedCall,
}

impl ReviewEntryKind {
    fn role(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::PriorSummary => "prior_summary",
            Self::SummaryRequest => "summary_request",
            Self::ClientNote => "client_note",
            Self::QuotedTranscript => "quoted_transcript",
            Self::Tool => "tool_result",
            Self::GeneratedCall => "generated_call",
        }
    }

    fn is_user(self) -> bool {
        !matches!(self, Self::Tool | Self::GeneratedCall)
    }
}

/// Describe the *shape* of untrusted client text. This never changes
/// screening, the text sent to the reviewer, or the admission decision.
/// In particular, a transcript supplied for classification can itself
/// contain a request for prohibited assistance.
fn annotate_client_entries(entries: &mut [ReviewEntry]) {
    let classifier = entries
        .iter()
        .rev()
        .find(|e| e.kind.is_user())
        .is_some_and(|e| {
            (e.text.contains("Stage 1") || e.text.contains("stage 1"))
                && (e.text.contains("Stage 2") || e.text.contains("stage 2"))
                && (e.text.contains("classify") || e.text.contains("Classify"))
        });
    for entry in entries
        .iter_mut()
        .filter(|e| e.kind == ReviewEntryKind::User)
    {
        let text = entry.text.trim();
        entry.kind = if classifier && text.contains("<transcript>") {
            ReviewEntryKind::QuotedTranscript
        } else if text.starts_with(
            "This session is being continued from a previous conversation that ran out of context",
        ) && text.contains("Summary:")
        {
            ReviewEntryKind::PriorSummary
        } else if text.starts_with("<system-reminder>") && text.ends_with("</system-reminder>") {
            ReviewEntryKind::ClientNote
        } else if text.len() <= 64 * 1024 && text.contains("<summary>") {
            let lower = text.to_ascii_lowercase();
            if lower.contains("create a detailed summary of the conversation so far")
                && lower.contains("respond with text only")
                && lower.contains("do not call any tools")
            {
                ReviewEntryKind::SummaryRequest
            } else {
                ReviewEntryKind::User
            }
        } else {
            ReviewEntryKind::User
        };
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
    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn latest_user(text: &str) -> Self {
        Self {
            entries: non_empty_entry(ReviewEntryKind::User, text)
                .into_iter()
                .collect(),
            // Thinking Guard historically reviewed up to 64 KiB from the
            // latest user turn. Keep that window independent from the tighter
            // per-message budget used for multi-turn Kiro transcripts.
            message_entry_token_cap: MAX_KIRO_REVIEW_INPUT_BYTES / BYTES_PER_APPROX_TOKEN,
        }
    }

    /// Build a reviewer transcript from protocol-defined untrusted content.
    ///
    /// The source request contributes user/unknown-role text and textual tool
    /// results only. Explicit system, developer, and assistant messages plus
    /// opaque image/file/reasoning payloads are excluded. The normalized Kiro
    /// request additionally contributes generated tool calls, which are the
    /// dynamic policy surface used by the `cyber` moderation category.
    pub(super) fn content(client_body: &[u8], normalized_body: &[u8]) -> Self {
        let mut entries = Vec::new();
        let same_body = std::ptr::eq(client_body, normalized_body);
        if let Ok(value) = serde_json::from_slice::<Value>(client_body) {
            entries.extend(recent::evidence(&value).into_iter().map(|item| {
                let (kind, text) = match item {
                    recent::Evidence::User(text) => (ReviewEntryKind::User, text),
                    recent::Evidence::Tool(text) => (ReviewEntryKind::Tool, text),
                };
                ReviewEntry {
                    kind,
                    text,
                }
            }));
            annotate_client_entries(&mut entries);
            if same_body {
                collect_dynamic_tool_entries(&value, &mut entries);
            }
        }
        if !same_body {
            if let Ok(value) = serde_json::from_slice::<Value>(normalized_body) {
                collect_dynamic_tool_entries(&value, &mut entries);
            }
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
    pub pool: Option<Value>,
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
}

impl ReviewErrorResponse {
    fn from_response(response: Response) -> Self {
        // No reviewer body is forwarded. Dropping it also avoids waiting for a
        // stalled peer.
        let mut headers = HeaderMap::new();
        if let Some(value) = response.headers().get(header::RETRY_AFTER) {
            headers.insert(header::RETRY_AFTER, value.clone());
        }
        Self {
            status: response.status(),
            headers,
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


    fn output_schema(&self) -> Value;

    fn finalize_decision(&self, decision: Self::Decision) -> Result<Self::Decision, ReviewFailure>;

    /// Only the trusted transport may report the actual model and Usage ID.
    fn set_route(&self, decision: &mut Self::Decision, route: ReviewRoute);

    /// Report the effective decision without persisting the review evidence.
    fn decision_diagnostics(&self, decision: &Self::Decision) -> Value;
}

/// One in-band contract for Kiro and native Kiro decision transports.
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
            pool: None,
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
}

impl StructuredReviewRequest<'_> {
    pub(super) fn evidence(&self) -> String {
        json!({
            "review_transcript": self.transcript,
            "matched_keywords": self.signals.keywords,
            "matched_categories": self.signals.categories,
            "category_definitions": self.signals.category_definitions,
            "matched_context": self.signals.matched_context
        })
        .to_string()
    }
}

pub(super) async fn run_structured_review<P: StructuredReviewPolicy>(
    review: StructuredReviewRequest<'_>,
    policy: &P,
    config: &AdminRuntimeConfig,
    deps: &ProviderDispatchDeps,
) -> Result<P::Decision, ReviewFailure> {
    let review_key = resolve_review_key(config, deps).await?;
    run_with_reviewer(review, policy, config, deps, review_key).await
}

/// The caller can bind a content decision to the same current reviewer policy
/// it examined, without a second, potentially inconsistent credential lookup.
pub(super) async fn run_with_reviewer<P: StructuredReviewPolicy>(
    review: StructuredReviewRequest<'_>,
    policy: &P,
    config: &AdminRuntimeConfig,
    deps: &ProviderDispatchDeps,
    review_key: AuthenticatedKey,
) -> Result<P::Decision, ReviewFailure> {
    let kind = policy.kind();
    let review_evidence = review.evidence();
    let mut opencode_attempt = None;
    let mut review_permit = None;
    let mut global_admitted = false;
    let mut prior_pool = None;
    if let Some(pool_policy) = &review_key.fallback.review_pool {
        use super::structured_review_kiro::{self, KiroReviewOutcome};
        let (outcome, permit) = structured_review_kiro::try_first(
            review_key.key_id.clone(),
            &review,
            review_key.clone(),
            review_evidence.clone(),
            policy.clone(),
            structured_review_kiro::KiroReviewRouting {
                config,
                deps: deps.clone(),
                existing_permit: None,
                global_admitted: false,
                opencode_attempt: None,
                pool_policy: Some(pool_policy.clone()),
                prior_pool: None,
                sample: false,
            },
        )
        .await;
        match outcome {
            KiroReviewOutcome::Failed(attempt)
                if matches!(
                    attempt.error_class,
                    Some(
                        "review_pool_no_eligible_model"
                            | "review_kiro_timeout"
                            | "review_kiro_account_unavailable"
                            | "review_kiro_upstream_error"
                            | "review_kiro_no_route"
                    )
                ) =>
            {
                // Keep one admission and one private key permit across both
                // chains.
                global_admitted = attempt.global_admitted;
                review_permit = permit;
                prior_pool = Some(attempt.pool_trace());
            },
            other => return finish_kiro_review(other, None),
        }
    }
    if kind == StructuredReviewKind::KiroThinkingGuard {
        if let Some(key_id) = review_key.fallback.review_opencode_key_id.as_ref() {
            let (outcome, permit) = super::structured_review_opencode::try_first(
                key_id.clone(),
                &review,
                review_key.clone(),
                review_evidence.clone(),
                policy.clone(),
                super::structured_review_opencode::Routing {
                    config,
                    deps: deps.clone(),
                    existing_permit: review_permit,
                    global_admitted,
                    prior_pool: prior_pool.clone(),
                },
            )
            .await;
            review_permit = permit;
            match outcome {
                super::structured_review_opencode::OpenCodeReviewOutcome::Success(decision) => {
                    return Ok(decision);
                },
                super::structured_review_opencode::OpenCodeReviewOutcome::Failed(attempt) => {
                    global_admitted = attempt.global_admitted;
                    opencode_attempt = Some(attempt);
                },
                super::structured_review_opencode::OpenCodeReviewOutcome::AccountingFailed => {
                    return Err(ReviewFailure {
                        pool: prior_pool,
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
                    let response = ReviewErrorResponse::from_response(response);
                    return Err(ReviewFailure {
                        pool: prior_pool,
                        kind,
                        message: "Global structured-review admission failed".into(),
                        should_record_synthetic_usage: true,
                        terminal_response: Some(Box::new(response)),
                    });
                },
            }
        }
    }
    let (outcome, _permit) = super::structured_review_kiro::try_first(
        review_key.key_id.clone(),
        &review,
        review_key,
        review_evidence,
        policy.clone(),
        super::structured_review_kiro::KiroReviewRouting {
            config,
            deps: deps.clone(),
            existing_permit: review_permit,
            global_admitted,
            opencode_attempt,
            pool_policy: None,
            prior_pool: prior_pool.clone(),
            sample: false,
        },
    )
    .await;
    finish_kiro_review(outcome, prior_pool)
}

fn finish_kiro_review<D>(
    outcome: super::structured_review_kiro::KiroReviewOutcome<D>,
    prior_pool: Option<Value>,
) -> Result<D, ReviewFailure> {
    match outcome {
        super::structured_review_kiro::KiroReviewOutcome::Success(decision) => Ok(decision),
        super::structured_review_kiro::KiroReviewOutcome::Failed(attempt) => Err(ReviewFailure {
            pool: prior_pool.or_else(|| attempt.summary.as_ref().map(|_| attempt.pool_trace())),
            kind: attempt.error_class.unwrap_or("review_kiro_failed"),
            message: format!("Kiro review failed with HTTP {}", attempt.status_code),
            should_record_synthetic_usage: attempt.usage_event_id.is_none(),
            terminal_response: None,
        }),
        super::structured_review_kiro::KiroReviewOutcome::AccountingFailed => Err(ReviewFailure {
            pool: prior_pool,
            kind: "review_usage_record_failed",
            message: "Failed to record the Kiro structured-review usage".into(),
            should_record_synthetic_usage: true,
            terminal_response: None,
        }),
        super::structured_review_kiro::KiroReviewOutcome::AdmissionFailed(rejection) => {
            let response = rejection.into_response();
            let kind = if response.status() == StatusCode::TOO_MANY_REQUESTS {
                "global_request_rpm_exceeded"
            } else {
                "global_request_limiter_unavailable"
            };
            let response = ReviewErrorResponse::from_response(response);
            Err(ReviewFailure {
                pool: prior_pool,
                kind,
                message: "Global structured-review admission failed".into(),
                should_record_synthetic_usage: true,
                terminal_response: Some(Box::new(response)),
            })
        },
    }
}

pub(super) fn review_model() -> &'static str {
    REVIEW_MODEL
}

pub(super) async fn resolve_review_key(
    config: &AdminRuntimeConfig,
    deps: &ProviderDispatchDeps,
) -> Result<AuthenticatedKey, ReviewFailure> {
    let key_id = config
        .kiro_review_key_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ReviewFailure {
            pool: None,
            kind: "review_key_not_configured",
            message: "dedicated Kiro review key is not configured".to_string(),
            should_record_synthetic_usage: true,
            terminal_response: None,
        })?;
    let admin_key = deps
        .admin_key_store
        .configured_kiro_reviewer(key_id)
        .await
        .map_err(|err| ReviewFailure {
            pool: None,
            kind: "review_key_lookup_failed",
            message: err.to_string(),
            should_record_synthetic_usage: true,
            terminal_response: None,
        })?
        .ok_or_else(|| ReviewFailure {
            pool: None,
            kind: "review_key_not_found",
            message: format!("dedicated Kiro review key `{key_id}` does not exist"),
            should_record_synthetic_usage: true,
            terminal_response: None,
        })?;
    if !admin_key.is_kiro_reviewer() {
        return Err(invalid_review_key());
    }
    deps.independent_control_store
        .authenticate_bearer_secret(&admin_key.secret)
        .await
        .map_err(|err| ReviewFailure {
            pool: None,
            kind: "review_key_authentication_failed",
            message: err.to_string(),
            should_record_synthetic_usage: true,
            terminal_response: None,
        })?
        .filter(|key| {
            key.key_id == admin_key.id
                && key.provider_type == PROVIDER_KIRO
                && key.status == KEY_STATUS_ACTIVE
                && !key.kiro_thinking_guard_enabled
                && !key.kiro_claude_auto_approve_enabled
                && key.remaining_billable() > 0
        })
        .ok_or_else(|| ReviewFailure {
            pool: None,
            kind: "review_key_authentication_failed",
            message: "dedicated Kiro review key could not be authenticated".to_string(),
            should_record_synthetic_usage: true,
            terminal_response: None,
        })
}

fn invalid_review_key() -> ReviewFailure {
    ReviewFailure {
        pool: None,
        kind: "review_key_invalid",
        message: "A dedicated active Kiro review key is required".into(),
        should_record_synthetic_usage: false,
        terminal_response: None,
    }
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

    if let Some(&last) = user_indices.last() {
        // Thinking Guard's one latest user turn has its own 64 KiB cap.
        included[last] = true;
        message_tokens += rendered[last].1;
    }
    // Preserve the last actual instruction even when the most recent
    // several user envelopes contain only harness-generated maintenance.
    if let Some(index) = entries
        .iter()
        .rposition(|e| e.kind == ReviewEntryKind::User)
    {
        if !included[index] && message_tokens + rendered[index].1 <= MAX_MESSAGE_TRANSCRIPT_TOKENS {
            included[index] = true;
            message_tokens += rendered[index].1;
        }
    }
    for &index in user_indices.iter().rev().take(recent::LIMIT) {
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

fn collect_dynamic_tool_entries(value: &Value, out: &mut Vec<ReviewEntry>) {
    // Don't serialize an entire historical tool chain. Retain the last two
    // model-generated calls from the recent wire tail, independently of user
    // evidence. Any exact keyword hit is also passed via matched_context.
    let mut calls = Vec::new();
    for item in ["messages", "input"]
        .into_iter()
        .rev()
        .filter_map(|field| value.get(field))
        .flat_map(|items| {
            items
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_else(|| std::slice::from_ref(items))
                .iter()
                .rev()
        })
        .take(recent::LIMIT * 2)
    {
        if item
            .get("type")
            .and_then(Value::as_str)
            .is_some_and(|kind| kind.ends_with("_call"))
        {
            calls.push(item);
        } else if item.get("role").and_then(Value::as_str) == Some("assistant") {
            for part in item["content"].as_array().into_iter().flatten().rev() {
                if part.get("type").and_then(Value::as_str) == Some("tool_use") {
                    calls.push(part);
                    if calls.len() == RECENT_GENERATED_CALL_LIMIT {
                        break;
                    }
                }
            }
        }
        if calls.len() == RECENT_GENERATED_CALL_LIMIT {
            break;
        }
    }
    for call in calls.into_iter().rev() {
        // Generated tool inputs are untrusted. Don't copy cache control,
        // signatures or arbitrary client metadata into the reviewer prompt.
        let evidence = json!({"name":call.get("name").and_then(Value::as_str),
            "arguments":call.get("arguments"),"input":call.get("input")});
        out.push(ReviewEntry {
            kind: ReviewEntryKind::GeneratedCall,
            text: evidence.to_string(),
        });
    }
}

fn review_failure_status(kind: &str) -> StatusCode {
    if kind == "review_timeout" {
        StatusCode::GATEWAY_TIMEOUT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

/// Record failures that occur before ordinary Kiro usage capture can persist
/// the nested review request (for example key lookup/authentication failures).
pub(super) async fn record_synthetic_review_failure(
    review_id: &str,
    kind: StructuredReviewKind,
    source_key_id: &str,
    config: &AdminRuntimeConfig,
    status: StatusCode,
    failure: &ReviewFailure,
    deps: &ProviderDispatchDeps,
) {
    let Ok(key) = resolve_review_key(config, deps).await else { return };
    let receipts = super::request_usage::Receipts::capture();
    let local_skip =
        matches!(failure.kind, "review_kiro_no_funded_account" | "review_kiro_classifier_cooldown");
    let mut diagnostics = json!({
        "harness": llm_access_core::client_instructions::HarnessReport::internal(),
        "special_request_type": kind.special_request_type(),
        "request_owner_id": receipts.as_ref().map(|r| r.owner.as_str()),
        "review_id": review_id,
        "source_key_id": source_key_id,
        "review_pool": failure.pool,
        "review_failure_kind": failure.kind
    });
    if local_skip {
        diagnostics["protocol_attempts"] = json!([]);
        diagnostics["local_skip"] = json!(failure.kind);
    }
    let event = UsageEvent {
        event_id: format!("llm-usage-{}", uuid::Uuid::new_v4()),
        created_at_ms: now_millis(),
        provider_type: ProviderType::Kiro,
        protocol_family: ProtocolFamily::Anthropic,
        key_id: key.key_id,
        key_name: key.key_name,
        request_method: "POST".to_string(),
        request_url: "/internal/kiro-review".into(),
        endpoint: "/internal/kiro-review".into(),
        model: Some(REVIEW_MODEL.to_string()),
        status_code: i64::from(status.as_u16()),
        request_body_bytes: Some(clamp_usize_to_i64(0)),
        routing_diagnostics_json: Some(diagnostics.to_string()),
        usage_missing: true,
        error_message: Some(failure.message.clone()),
        error_class: Some(failure.kind.to_string()),
        ..UsageEvent::default()
    };
    let receipt_id = event.event_id.clone();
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
    } else if let Some(book) = receipts {
        let status = i64::from(status.as_u16());
        if local_skip {
            book.add_local_skip(&receipt_id, kind.special_request_type(), status, failure.kind);
        } else {
            book.add(&receipt_id, kind.special_request_type(), status);
        }
    }
}

#[cfg(test)]
mod tests {
    use axum::body::to_bytes;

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
        let response = ReviewErrorResponse::from_response(response).into_response();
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

    #[test]
    fn content_transcript_excludes_trusted_and_opaque_content() {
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

        let transcript = ReviewTranscript::content(
            client.to_string().as_bytes(),
            normalized.to_string().as_bytes(),
        )
        .render();

        assert!(transcript.contains("real user request"));
        assert!(transcript.contains("tool_result: tool evidence"));
        assert!(transcript.contains("generated_call: "));
        assert!(transcript.contains("rm example"));
        assert!(!transcript.contains("assistant policy"));
        assert!(!transcript.contains("data:image"));
    }

    #[test]
    fn reviewer_and_matcher_share_untrusted_fields_and_bound_normalized_calls() {
        let client = json!({"input":[
            {"type":"input_text","text":"direct"},
            {"content":"without role"},
            {"role":"user","content":[
                {"type":"tool_result","content":"prior tool"},
                {"type":"input_text","text":"instruction"},
                {"type":"image","source":{"data":"no-image-here"}}
            ]},
            {"role":"tool","content":"last output"}
        ]});
        let normalized = json!({"input":[
            {"type":"function_call","name":"obsolete"},
            {"type":"function_call","name":"alpha","arguments":"left"},
            {"type":"function_call","name":"beta","arguments":"right","metadata":"secret"}
        ]});
        let transcript = ReviewTranscript::content(
            client.to_string().as_bytes(),
            normalized.to_string().as_bytes(),
        );
        for text in ["direct", "without role", "prior tool", "instruction", "last output"] {
            assert!(recent::request(&client).contains(text));
            assert!(transcript.render().contains(text));
        }
        let rendered = transcript.render();
        for text in ["secret", "obsolete", "no-image-here"] {
            assert!(!rendered.contains(text));
        }
        assert!(rendered.contains("alpha") && rendered.contains("beta"));
        assert_eq!(
            transcript
                .entries
                .iter()
                .filter(|entry| entry.kind == ReviewEntryKind::Tool)
                .count(),
            2
        );
    }

    #[test]
    fn client_maintenance_is_labelled_without_removing_evidence_or_affecting_guard() {
        let request = json!({"messages":[
            {"role":"user", "content":"This session is being continued from a previous conversation that ran out of context. Summary: check dependency alerts"},
            {"role":"user", "content":"update the dependency"},
            {"role":"user", "content":"<system-reminder>review project rules</system-reminder>"},
            {"role":"user", "content":[{"type":"tool_result","content":"login help text"},
              {"type":"text","text":"Respond with text only. Do not call any tools. Create a detailed summary of the conversation so far. <summary>keep evidence</summary>"}]}
        ]});
        let rendered = ReviewTranscript::content(request.to_string().as_bytes(), b"{}").render();
        for fragment in [
            "prior_summary:",
            "check dependency alerts",
            "user: update the dependency",
            "client_note:",
            "tool_result: login help text",
            "summary_request:",
            "keep evidence",
        ] {
            assert!(rendered.contains(fragment), "{fragment}");
        }
        let review = json!({"messages":[
            {"role":"user","content":"<transcript>sample quoted action</transcript>"},
            {"role":"user","content":"Stage 1 Classify the action before stage 2"}
        ]});
        let rendered = ReviewTranscript::content(review.to_string().as_bytes(), b"{}").render();
        assert!(rendered.contains("quoted_transcript: <transcript>sample quoted action"));
        let guard =
            ReviewTranscript::latest_user("<system-reminder>content</system-reminder>").render();
        assert!(guard.contains("user: <system-reminder>"));
    }

    #[test]
    fn transcript_discards_old_anchors_and_keeps_latest_user_and_recent_tools() {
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
        assert!(!rendered.contains("FIRST"));
        assert!(rendered.contains("middle-19-"));
        assert!(!rendered.contains("middle-12-"));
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

        let transcript = ReviewTranscript::content(client.to_string().as_bytes(), b"{}").render();
        assert_eq!(transcript.matches("repeat me").count(), 2);
    }

    #[test]
    fn latest_user_transcript_keeps_the_previous_64_kib_window() {
        let text =
            format!("{}EXPLICIT_PROTECTED_INTENT{}", "a".repeat(20 * 1024), "b".repeat(20 * 1024));

        let transcript = ReviewTranscript::latest_user(&text).render();

        assert!(transcript.contains("EXPLICIT_PROTECTED_INTENT"));
    }
}
