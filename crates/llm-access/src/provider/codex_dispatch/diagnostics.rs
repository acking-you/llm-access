//! Codex routing diagnostics, cooldown policy, and local rejection helpers.

use std::time::Duration;

use axum::{
    body::Bytes,
    http::{header, StatusCode},
    response::Response,
};
use llm_access_codex::request::apply_gpt53_codex_spark_mapping;
use llm_access_core::{
    moderation::normalize_moderation_text,
    store::{NewModerationBannedSession, MODERATION_UPSTREAM_POLICY_HASH_PREFIX},
};
use serde_json::{json, Value};

use super::super::{
    codex_error_disposition::*, codex_session_rejection::CodexSessionRejectionEntry, codex_sse::*,
    codex_upstream_error::*, errors::*, route_selection::CodexRouteSelectionDiagnostics,
    usage_meta::*, util::now_millis, *,
};
use crate::moderation::*;

pub(super) fn structured_review_routing_diagnostics(
    context: &super::super::StructuredReviewContext,
) -> Value {
    json!({
        "special_request_type": context.kind.special_request_type(),
        "review_id": context.review_id,
        "source_key_id": context.source_key_id,
        "review_session_id": context.source_session_id,
        "review_parent_thread_id": context.source_parent_thread_id,
        "review_thread_id": context.reviewer_thread_id,
        "review_prompt_cache_key": context.prompt_cache_key,
        "matched_keywords": context.matched_keywords,
        "matched_categories": context.matched_categories,
        "matched_context": context.matched_context,
        "review_node_timeout_ms": context.node_timeout.map(|timeout| timeout.as_millis()),
    })
}

pub(super) fn remember_codex_affinity(
    affinity: &CodexSessionAffinity,
    affinity_id: Option<&CodexAffinityId>,
    account_name: &str,
    config: &CodexAffinityRuntimeConfig,
) {
    if let Some(affinity_id) = affinity_id {
        tracing::debug!(
            account = %account_name,
            affinity_key = %session_preview(&affinity_id.key),
            "codex session affinity recorded"
        );
        affinity.remember(affinity_id, account_name, config);
    }
}

pub(super) fn session_preview(session_id: &str) -> String {
    session_id.chars().take(32).collect()
}

pub(super) fn strict_session_rejection_message(rejection: &CodexSessionRejectionEntry) -> String {
    let blocked_age_secs = rejection.blocked_at.elapsed().as_secs();
    format!(
        "This Codex session is blocked for this key after a previous {} error on account {} {}s \
         ago. start a new session to continue. Upstream message: {}",
        rejection.error_class.as_str(),
        rejection.account_name,
        blocked_age_secs,
        rejection.message
    )
}

pub(in crate::provider) fn codex_status_for_error_class(
    default_status: StatusCode,
    class: CodexUpstreamErrorClass,
) -> StatusCode {
    match class {
        CodexUpstreamErrorClass::ContextWindowExceeded
        | CodexUpstreamErrorClass::CyberPolicy
        | CodexUpstreamErrorClass::MisalignmentPolicyViolation
        | CodexUpstreamErrorClass::PolicyViolation
        | CodexUpstreamErrorClass::InvalidRequest
        | CodexUpstreamErrorClass::InvalidPrompt
        | CodexUpstreamErrorClass::RemoteContentTimeout => StatusCode::BAD_REQUEST,
        CodexUpstreamErrorClass::UsageNotIncluded => StatusCode::PAYMENT_REQUIRED,
        CodexUpstreamErrorClass::QuotaExceeded | CodexUpstreamErrorClass::Retryable => {
            StatusCode::TOO_MANY_REQUESTS
        },
        CodexUpstreamErrorClass::ServerOverloaded | CodexUpstreamErrorClass::FlexUnavailable => {
            StatusCode::SERVICE_UNAVAILABLE
        },
        CodexUpstreamErrorClass::Stream | CodexUpstreamErrorClass::UnexpectedStatus => {
            if default_status.is_success() {
                StatusCode::BAD_GATEWAY
            } else {
                default_status
            }
        },
    }
}

/// Record the upstream error class on the usage event, and flag it as a
/// permanently session-blocking failure when its disposition is a strict
/// session block, so the usage log can surface both without re-deriving the
/// classification at read time.
pub(super) fn capture_codex_error_classification(
    meta: &mut ProviderUsageMetadata,
    error: &CodexClassifiedUpstreamError,
) {
    meta.capture_error_class(error.class.as_str());
    let mut diagnostics = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let mut upstream_error = serde_json::Map::new();
    upstream_error.insert("class".to_string(), json!(error.class.as_str()));
    if let Some(limit_id) = error.limit_id.as_deref() {
        upstream_error.insert("limit_id".to_string(), json!(limit_id));
    }
    if let Some(limit_name) = error.limit_name.as_deref() {
        upstream_error.insert("limit_name".to_string(), json!(limit_name));
    }
    if let Some(used_percent) = error.primary_used_percent {
        upstream_error.insert("primary_used_percent".to_string(), json!(used_percent));
    }
    if let Some(minutes) = error.limit_window_minutes {
        upstream_error.insert("limit_window_minutes".to_string(), json!(minutes));
    }
    if let Some(reset_at) = error.primary_reset_at {
        upstream_error.insert("primary_reset_at".to_string(), json!(reset_at));
    }
    if let Some(used_percent) = error.secondary_used_percent {
        upstream_error.insert("secondary_used_percent".to_string(), json!(used_percent));
    }
    if let Some(reset_at) = error.secondary_reset_at {
        upstream_error.insert("secondary_reset_at".to_string(), json!(reset_at));
    }
    if let Some(retry_after) = error.retry_after {
        upstream_error.insert(
            "retry_after_ms".to_string(),
            json!(retry_after.as_millis().min(u128::from(u64::MAX)) as u64),
        );
    }
    diagnostics.insert("codex_upstream_error".to_string(), Value::Object(upstream_error));
    meta.routing_diagnostics_json = Some(Value::Object(diagnostics).to_string());
    if matches!(codex_error_disposition(error), CodexErrorDisposition::ReturnToClient {
        strict_session_block: true,
    }) {
        meta.mark_session_blocked();
    }
}

pub(in crate::provider) fn maybe_record_codex_upstream_policy_ban(
    gate: &Arc<ModerationGate>,
    key: &AuthenticatedKey,
    prepared: &llm_access_codex::types::PreparedGatewayRequest,
    meta: &ProviderUsageMetadata,
    error: &CodexClassifiedUpstreamError,
) -> Option<String> {
    if !matches!(codex_error_disposition(error), CodexErrorDisposition::ReturnToClient {
        strict_session_block: true,
    }) {
        return None;
    }
    if !gate.recording_enabled() {
        return None;
    }

    let request_body = captured_policy_request_body(prepared, meta);
    let session_id = prepared
        .resolved_session_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let session_key = match session_id {
        Some(session_id) => {
            moderation_session_key(MODERATION_PROVIDER_CODEX, &key.key_id, session_id)
        },
        None => {
            derived_moderation_session_key(MODERATION_PROVIDER_CODEX, &key.key_id, request_body)
        },
    };
    if let crate::moderation::ModerationPrecheck::Blocked {
        review_id,
    } = gate.precheck(Some(&session_key))
    {
        return Some(review_id);
    }
    let matched_keyword = normalize_moderation_text(&format!("upstream {}", error.class.as_str()));
    let request_text = moderation_text_for_json_body(request_body)
        .filter(|text| !text.is_empty())
        .unwrap_or_else(|| normalize_moderation_text(&moderation_body_text(request_body)));
    let (normalized_text, match_start) = if request_text.is_empty() {
        (matched_keyword.clone(), 0)
    } else {
        let match_start = request_text.len() + 1;
        (format!("{request_text} {matched_keyword}"), match_start)
    };
    let match_end = match_start + matched_keyword.len();
    let hit_key = moderation_hit_key_parts(
        &session_key,
        &normalized_text,
        &matched_keyword,
        match_start,
        match_end,
    );
    let matched_context = format!(
        "upstream rejected request with {}: {}",
        error.class.as_str(),
        error.message.trim()
    );

    gate.note_blocked_request();
    gate.ban_session(NewModerationBannedSession {
        review_confirmed: false,
        hit_key: hit_key.clone(),
        session_key,
        provider: MODERATION_PROVIDER_CODEX.to_string(),
        key_id: key.key_id.clone(),
        key_name: key.key_name.clone(),
        session_id: session_id.unwrap_or_default().to_string(),
        matched_keyword,
        matched_categories: codex_upstream_policy_categories(error.class),
        matched_context,
        match_start: match_start.min(i64::MAX as usize) as i64,
        match_end: match_end.min(i64::MAX as usize) as i64,
        match_prefix_sha256: moderation_match_prefix_sha256(&normalized_text, match_start),
        keyword_set_hash: format!(
            "{MODERATION_UPSTREAM_POLICY_HASH_PREFIX}{}",
            error.class.as_str()
        ),
        endpoint: prepared.original_path.clone(),
        model: prepared
            .client_visible_model
            .clone()
            .or_else(|| prepared.model.clone())
            .unwrap_or_default(),
        client_ip: meta.client_ip.clone(),
        request_headers_json: meta.request_headers_json.clone(),
        request_body_json: moderation_body_text(request_body),
        banned_at_ms: now_millis(),
    });
    Some(hit_key)
}

pub(super) fn codex_policy_message(message: &str, review_id: Option<&str>) -> String {
    match review_id {
        Some(review_id) => format!("{} Moderation review id: {review_id}.", message.trim()),
        None => message.to_string(),
    }
}

pub(super) fn captured_policy_request_body<'a>(
    prepared: &'a llm_access_codex::types::PreparedGatewayRequest,
    meta: &'a ProviderUsageMetadata,
) -> &'a [u8] {
    meta.client_request_body_json
        .as_deref()
        .filter(|body| !body.is_empty())
        .or_else(|| {
            meta.upstream_request_body_json
                .as_deref()
                .filter(|body| !body.is_empty())
        })
        .unwrap_or_else(|| prepared.client_request_body_or_upstream().as_ref())
}

pub(super) fn codex_upstream_policy_categories(class: CodexUpstreamErrorClass) -> Vec<String> {
    match class {
        CodexUpstreamErrorClass::CyberPolicy => vec!["cyber".to_string()],
        CodexUpstreamErrorClass::MisalignmentPolicyViolation => {
            vec!["misalignment_policy".to_string()]
        },
        CodexUpstreamErrorClass::PolicyViolation => vec!["policy".to_string()],
        _ => vec!["upstream_policy".to_string()],
    }
}

pub(super) fn maybe_remember_codex_session_rejection(
    rejection: &super::super::codex_session_rejection::CodexSessionRejection,
    enabled: bool,
    affinity_id: Option<&CodexAffinityId>,
    error: &CodexClassifiedUpstreamError,
    account_name: &str,
    config: &CodexAffinityRuntimeConfig,
) {
    if !enabled {
        return;
    }
    let CodexErrorDisposition::ReturnToClient {
        strict_session_block: true,
    } = codex_error_disposition(error)
    else {
        return;
    };
    let Some(affinity_id) = affinity_id else {
        return;
    };
    tracing::warn!(
        account = %account_name,
        error_class = %error.class.as_str(),
        session = %session_preview(&affinity_id.key),
        "codex strict session rejection recorded"
    );
    rejection.remember(affinity_id, error.class, &error.message, account_name, config);
}

pub(super) fn has_codex_failover_candidate(
    routes: &[ProviderCodexRoute],
    failed_accounts: &HashSet<String>,
    current_account: &str,
) -> bool {
    let current_identity = routes
        .iter()
        .find(|route| route.account_name == current_account)
        .map(|route| &route.rpm_identity);
    routes.iter().any(|candidate| {
        candidate.account_name != current_account
            && Some(&candidate.rpm_identity) != current_identity
            && !failed_accounts.contains(&candidate.account_name)
    })
}

pub(super) fn normalize_codex_rpm_limits(routes: &mut [ProviderCodexRoute]) {
    let mut minimum_by_identity = HashMap::<String, u64>::new();
    for route in routes.iter() {
        minimum_by_identity
            .entry(route.rpm_identity.clone())
            .and_modify(|limit| *limit = (*limit).min(route.account_request_rpm_limit.max(1)))
            .or_insert_with(|| route.account_request_rpm_limit.max(1));
    }
    for route in routes {
        if let Some(limit) = minimum_by_identity.get(&route.rpm_identity) {
            route.account_request_rpm_limit = *limit;
        }
    }
}

pub(super) fn exclude_codex_rpm_identity(
    routes: &[ProviderCodexRoute],
    failed_accounts: &mut HashSet<String>,
    rpm_identity: &str,
) {
    failed_accounts.extend(
        routes
            .iter()
            .filter(|route| route.rpm_identity == rpm_identity)
            .map(|route| route.account_name.clone()),
    );
}

pub(super) fn has_unfailed_codex_route(
    routes: &[ProviderCodexRoute],
    failed_accounts: &HashSet<String>,
) -> bool {
    routes
        .iter()
        .any(|route| !failed_accounts.contains(&route.account_name))
}

pub(super) fn codex_rpm_limit_response(endpoint: &str, rejection: RpmLimitRejection) -> Response {
    let retry_after_seconds = duration_ceil_seconds(rejection.retry_after);
    let message = format!(
        "account_rpm_limit_exceeded: observed {}/{} request starts in the rolling 60s window; \
         retry after {retry_after_seconds} seconds.",
        rejection.observed, rejection.limit
    );
    let mut response = codex_surface_error_response_with_code(
        endpoint,
        StatusCode::TOO_MANY_REQUESTS,
        &message,
        Some("account_rpm_limit_exceeded"),
    );
    if let Ok(value) = header::HeaderValue::from_str(&retry_after_seconds.to_string()) {
        response.headers_mut().insert(header::RETRY_AFTER, value);
    }
    response
}

pub(super) fn shorter_rpm_rejection(
    current: Option<RpmLimitRejection>,
    candidate: RpmLimitRejection,
) -> RpmLimitRejection {
    current
        .filter(|current| current.retry_after <= candidate.retry_after)
        .unwrap_or(candidate)
}

pub(super) fn codex_saved_upstream_failure_response(
    endpoint: &str,
    error: &CodexClassifiedUpstreamError,
) -> Response {
    let mut response = codex_surface_error_response_with_code(
        endpoint,
        error.status,
        &error.message,
        error.surface_error_code(),
    );
    if let Some(retry_after) = error.remaining_retry_after() {
        if let Ok(value) =
            header::HeaderValue::from_str(&duration_ceil_seconds(retry_after).to_string())
        {
            response.headers_mut().insert(header::RETRY_AFTER, value);
        }
    }
    response
}

pub(super) fn duration_ceil_seconds(duration: Duration) -> u64 {
    duration
        .as_secs()
        .saturating_add(u64::from(duration.subsec_nanos() > 0))
        .max(1)
}

pub(super) fn resolved_codex_limit_ids_by_account(
    cooldowns: &CodexAccountCooldowns,
    routes: &[ProviderCodexRoute],
    prepared: &llm_access_codex::types::PreparedGatewayRequest,
) -> HashMap<String, String> {
    routes
        .iter()
        .filter_map(|route| {
            let prepared =
                apply_gpt53_codex_spark_mapping(prepared, route.map_gpt53_codex_to_spark).ok()?;
            let model = prepared.model.as_deref()?;
            cooldowns
                .resolve_limit(&route.account_name, model)
                .map(|limit_id| (route.account_name.clone(), limit_id))
        })
        .collect()
}

#[derive(Clone, Copy)]
pub(super) enum CodexLocalRejectionKind<'a> {
    KeyConcurrency { message: &'a str },
    RoutesCoolingDown { message: &'a str },
    RoutesOverloaded { message: &'a str },
}

impl<'a> CodexLocalRejectionKind<'a> {
    fn fields(self) -> (&'a str, &'static str, &'static str) {
        match self {
            Self::KeyConcurrency {
                message,
            } => (message, "key_concurrency", "codex_key_concurrency_limit"),
            Self::RoutesCoolingDown {
                message,
            } => (message, "codex_all_routes_cooling_down", "codex_all_routes_cooling_down"),
            Self::RoutesOverloaded {
                message,
            } => (message, "server_overloaded", "server_is_overloaded"),
        }
    }
}

pub(super) async fn record_codex_local_rejection_usage(
    control_store: &dyn llm_access_core::store::ControlStore,
    key: &AuthenticatedKey,
    prepared: &llm_access_codex::types::PreparedGatewayRequest,
    endpoint: &str,
    body: &Bytes,
    meta: &mut ProviderUsageMetadata,
    kind: CodexLocalRejectionKind<'_>,
) {
    let (message, class, code) = kind.fields();
    capture_client_request_body_json(meta, body);
    capture_error_message(meta, message);
    meta.capture_error_class(class);
    let error_body = match kind {
        CodexLocalRejectionKind::KeyConcurrency {
            ..
        } => codex_surface_error_body_with_code(
            endpoint,
            StatusCode::TOO_MANY_REQUESTS,
            message,
            Some(code),
        ),
        CodexLocalRejectionKind::RoutesCoolingDown {
            ..
        } => codex_all_routes_cooling_down_body(endpoint, message),
        CodexLocalRejectionKind::RoutesOverloaded {
            ..
        } => codex_all_routes_overloaded_body(endpoint, message),
    };
    capture_error_body(meta, &error_body);
    record_codex_preflight_failure(CodexPreflightFailureRecord {
        control_store,
        key,
        endpoint,
        model: prepared
            .client_visible_model
            .clone()
            .or_else(|| prepared.model.clone()),
        status: match kind {
            CodexLocalRejectionKind::RoutesOverloaded {
                ..
            } => StatusCode::SERVICE_UNAVAILABLE,
            _ => StatusCode::TOO_MANY_REQUESTS,
        },
        meta,
    })
    .await;
}

pub(super) struct CodexReviewFailureRejection<'a> {
    pub(super) review_id: &'a str,
    pub(super) failure: super::super::structured_review::ReviewFailure,
    pub(super) diagnostics: Value,
}

pub(super) async fn reject_codex_content_review_failure(
    control_store: &dyn ControlStore,
    key: &AuthenticatedKey,
    prepared: &llm_access_codex::types::PreparedGatewayRequest,
    endpoint: &str,
    body: &Bytes,
    meta: &mut ProviderUsageMetadata,
    failure: CodexReviewFailureRejection<'_>,
) -> Response {
    tracing::warn!(
        review_id = failure.review_id,
        failure_kind = failure.failure.kind,
        error = failure.failure.message,
        diagnostics = %failure.diagnostics,
        "Codex content review failed closed"
    );
    let public_message =
        format!("Content review is temporarily unavailable. Review id: {}.", failure.review_id);
    let status = failure.failure.status();
    merge_routing_diagnostics_json(meta, &failure.diagnostics.to_string());
    capture_client_request_body_json(meta, body);
    capture_error_message(meta, &failure.failure.message);
    meta.capture_error_class(failure.failure.kind);
    if let Some(response) = &failure.failure.terminal_response {
        capture_response_body(meta, &String::from_utf8_lossy(&response.body));
    } else {
        capture_error_body(meta, &codex_surface_error_body(endpoint, status, &public_message));
    }
    record_codex_preflight_failure(CodexPreflightFailureRecord {
        control_store,
        key,
        endpoint,
        model: prepared
            .client_visible_model
            .clone()
            .or_else(|| prepared.model.clone()),
        status,
        meta,
    })
    .await;
    failure.failure.terminal_response.map_or_else(
        || codex_surface_error_response(endpoint, status, &public_message),
        |response| response.into_response(),
    )
}

pub(super) fn capture_codex_selection_diagnostics(
    meta: &mut ProviderUsageMetadata,
    diagnostics: &CodexRouteSelectionDiagnostics,
) {
    for reason in &diagnostics.reasons {
        let count = match *reason {
            "account_cooldown" => diagnostics.account_cooldown_count,
            "model_limit_cooldown" => diagnostics.model_limit_cooldown_count,
            "model_overload_cooldown" => diagnostics.model_overload_cooldown_count,
            "account_concurrency" => diagnostics.account_concurrency_count,
            "account_rpm" => diagnostics.account_rpm_count,
            "account_pacing" => diagnostics.account_pacing_count,
            _ => 1,
        };
        capture_codex_route_rejection_count(meta, reason, count.max(1));
    }
    if diagnostics.account_cooldown_count > 0
        || diagnostics.model_limit_cooldown_count > 0
        || diagnostics.model_overload_cooldown_count > 0
        || diagnostics.account_concurrency_count > 0
        || diagnostics.account_rpm_count > 0
        || diagnostics.account_pacing_count > 0
    {
        let mut selection = meta
            .routing_diagnostics_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|value| value.get("codex_cooldown_selection").cloned())
            .and_then(|value| value.as_object().cloned())
            .unwrap_or_default();
        for (field, value) in [
            ("account_cooldown_count", diagnostics.account_cooldown_count),
            ("model_limit_cooldown_count", diagnostics.model_limit_cooldown_count),
            ("model_overload_cooldown_count", diagnostics.model_overload_cooldown_count),
            ("account_concurrency_count", diagnostics.account_concurrency_count),
            ("account_rpm_count", diagnostics.account_rpm_count),
            ("account_pacing_count", diagnostics.account_pacing_count),
        ] {
            let previous = selection
                .get(field)
                .and_then(Value::as_u64)
                .unwrap_or_default();
            selection.insert(field.to_string(), json!(previous.saturating_add(value)));
        }
        let previous_shortest = selection
            .get("shortest_remaining_ms")
            .and_then(Value::as_u64);
        let shortest = match (previous_shortest, diagnostics.shortest_cooldown_ms) {
            (Some(previous), Some(current)) => Some(previous.min(current)),
            (Some(previous), None) => Some(previous),
            (None, current) => current,
        };
        selection
            .insert("shortest_remaining_ms".to_string(), shortest.map_or(Value::Null, Value::from));
        merge_routing_diagnostics_json(
            meta,
            &json!({"codex_cooldown_selection": selection}).to_string(),
        );
    }
}

pub(super) fn capture_codex_route_rejection(meta: &mut ProviderUsageMetadata, reason: &str) {
    capture_codex_route_rejection_count(meta, reason, 1);
}

fn capture_codex_route_rejection_count(meta: &mut ProviderUsageMetadata, reason: &str, count: u64) {
    let reason = reason.trim();
    if reason.is_empty() || count == 0 {
        return;
    }
    let mut diagnostics = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let mut reasons = diagnostics
        .remove("codex_route_rejections")
        .and_then(|value| value.as_array().cloned())
        .unwrap_or_default()
        .into_iter()
        .filter_map(|value| value.as_str().map(ToString::to_string))
        .collect::<std::collections::BTreeSet<_>>();
    reasons.insert(reason.to_string());
    diagnostics.insert(
        "codex_route_rejections".to_string(),
        Value::Array(reasons.into_iter().map(Value::String).collect()),
    );
    meta.routing_diagnostics_json = Some(Value::Object(diagnostics).to_string());
    for _ in 0..count.min(64) {
        append_routing_diagnostic_event(
            meta,
            "codex_route_rejection_events",
            json!({"reason": reason}),
        );
    }
}

pub(in crate::provider) fn capture_codex_local_rpm_rejection(
    meta: &mut ProviderUsageMetadata,
    rejection: RpmLimitRejection,
) {
    capture_codex_route_rejection(meta, "account_rpm_limit");
    merge_routing_diagnostics_json(
        meta,
        &json!({
            "codex_local_rpm": {
                "limit": rejection.limit,
                "observed": rejection.observed,
                "retry_after_ms": rejection.retry_after.as_millis().min(u128::from(u64::MAX)) as u64,
                "scope": "account_rpm_identity",
            }
        })
        .to_string(),
    );
}

pub(super) fn is_codex_upstream_quota(error: &CodexClassifiedUpstreamError) -> bool {
    error.class == CodexUpstreamErrorClass::QuotaExceeded || error.limit_id.is_some()
}

pub(super) fn single_resolved_limit_id(
    routes: &[ProviderCodexRoute],
    limit_ids_by_account: &HashMap<String, String>,
) -> Option<String> {
    let first = limit_ids_by_account.get(&routes.first()?.account_name)?;
    routes
        .iter()
        .all(|route| limit_ids_by_account.get(&route.account_name) == Some(first))
        .then(|| first.clone())
}

#[derive(Debug, Clone, Copy)]
pub(super) enum CodexCooldownScope {
    Account,
    ModelLimit,
    ModelOverload,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct CodexCooldownDecision {
    pub(super) scope: CodexCooldownScope,
    pub(super) cooldown: Duration,
}

impl CodexCooldownScope {
    fn as_str(self) -> &'static str {
        match self {
            Self::Account => "account",
            Self::ModelLimit => "model_limit",
            Self::ModelOverload => "model_overload",
        }
    }
}

pub(super) fn capture_codex_cooldown_event(
    meta: &mut ProviderUsageMetadata,
    account_name: &str,
    model: Option<&str>,
    error: &CodexClassifiedUpstreamError,
    cooldown: Duration,
    scope: CodexCooldownScope,
) {
    let mut event = json!({
        "source": "upstream",
        "status": error.status.as_u16(),
        "reason": error.class.as_str(),
        "scope": scope.as_str(),
        "account_name": account_name,
        "model": model,
        "cooldown_ms": cooldown.as_millis().min(u128::from(u64::MAX)) as u64,
        "disposition": "failover_with_cooldown",
    });
    if let Some(object) = event.as_object_mut() {
        if let Some(limit_id) = error.limit_id.as_deref() {
            object.insert("limit_id".to_string(), json!(limit_id));
        }
        if let Some(limit_name) = error.limit_name.as_deref() {
            object.insert("limit_name".to_string(), json!(limit_name));
        }
        if let Some(retry_after) = error.retry_after {
            object.insert(
                "retry_after_ms".to_string(),
                json!(retry_after.as_millis().min(u128::from(u64::MAX)) as u64),
            );
        }
    }
    append_routing_diagnostic_event(meta, "codex_cooldown_events", event);
}

pub(super) fn mark_codex_disposition_cooldown(
    cooldowns: &CodexAccountCooldowns,
    account_name: &str,
    upstream_model: Option<&str>,
    error: &CodexClassifiedUpstreamError,
    fallback: Duration,
) -> CodexCooldownDecision {
    if error.class == CodexUpstreamErrorClass::ServerOverloaded {
        if let Some(upstream_model) = upstream_model {
            cooldowns.mark_model_overload_cooldown(account_name, upstream_model, fallback);
            return CodexCooldownDecision {
                scope: CodexCooldownScope::ModelOverload,
                cooldown: fallback,
            };
        }
        cooldowns.mark_account_cooldown(account_name, fallback);
        return CodexCooldownDecision {
            scope: CodexCooldownScope::Account,
            cooldown: fallback,
        };
    }
    if error.class == CodexUpstreamErrorClass::QuotaExceeded || error.limit_id.is_some() {
        let cooldown = codex_quota_cooldown(error, fallback);
        if let (Some(upstream_model), Some(limit_id)) = (upstream_model, error.limit_id.as_deref())
        {
            cooldowns.learn_limit(account_name, upstream_model, limit_id);
            cooldowns.mark_limit_cooldown(account_name, limit_id, cooldown);
            return CodexCooldownDecision {
                scope: CodexCooldownScope::ModelLimit,
                cooldown,
            };
        } else {
            cooldowns.mark_account_cooldown(account_name, cooldown);
        }
        return CodexCooldownDecision {
            scope: CodexCooldownScope::Account,
            cooldown,
        };
    }
    cooldowns.mark_account_cooldown(account_name, fallback);
    CodexCooldownDecision {
        scope: CodexCooldownScope::Account,
        cooldown: fallback,
    }
}

pub(super) fn effective_codex_disposition_cooldown(
    error: &CodexClassifiedUpstreamError,
    disposition_cooldown: Duration,
    configured_upstream_error_cooldown: Duration,
) -> Duration {
    if let Some(retry_after) = error.retry_after {
        return retry_after;
    }
    if error.class == CodexUpstreamErrorClass::ServerOverloaded {
        configured_upstream_error_cooldown
    } else {
        disposition_cooldown
    }
}

pub(super) fn maybe_mark_codex_disposition_cooldown(
    cooldowns: &CodexAccountCooldowns,
    account_name: &str,
    upstream_model: Option<&str>,
    error: &CodexClassifiedUpstreamError,
    configured_upstream_error_cooldown: Duration,
    meta: &mut ProviderUsageMetadata,
) {
    if let CodexErrorDisposition::FailoverWithCooldown {
        cooldown,
    } = codex_error_disposition(error)
    {
        let cooldown = effective_codex_disposition_cooldown(
            error,
            cooldown,
            configured_upstream_error_cooldown,
        );
        let decision = mark_codex_disposition_cooldown(
            cooldowns,
            account_name,
            upstream_model,
            error,
            cooldown,
        );
        capture_codex_cooldown_event(
            meta,
            account_name,
            upstream_model,
            error,
            decision.cooldown,
            decision.scope,
        );
    }
}

pub(super) fn codex_quota_cooldown(
    error: &CodexClassifiedUpstreamError,
    fallback: Duration,
) -> Duration {
    let now_seconds = now_millis().max(0) as u64 / 1_000;
    let exhausted_reset = [
        (error.primary_used_percent, error.primary_reset_at),
        (error.secondary_used_percent, error.secondary_reset_at),
    ]
    .into_iter()
    .filter(|(used_percent, _)| used_percent.is_some_and(|value| value >= 100.0))
    .filter_map(|(_, reset_at)| reset_at)
    .filter_map(|reset_at| u64::try_from(reset_at).ok())
    .filter(|reset_at| *reset_at > now_seconds)
    .max();
    exhausted_reset
        .map(|reset_at| Duration::from_secs(reset_at - now_seconds))
        .or(error.retry_after)
        .unwrap_or(fallback)
}

pub(super) fn codex_usage_pre_subtraction_tokens(meta: &ProviderUsageMetadata) -> u64 {
    meta.routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.get("codex_usage_pre_subtraction").cloned())
        .and_then(|value| value.get("configured_tokens").and_then(Value::as_u64))
        .filter(|tokens| *tokens > 0)
        .unwrap_or(0)
}
