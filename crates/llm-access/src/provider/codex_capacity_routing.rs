//! Shared HTTP/WebSocket account admission and its request-level explanation.
//!
//! ```text
//! client session + key ──> existing/response binding ──> preferred/pinned account
//!                                    │
//! normal pass: all eligible accounts ─┤  reuse a root or admit a new root
//!                                    │  no normal capacity remains
//! overflow pass: enabled accounts ────┘  attach a new thread under a same-key root
//!       │
//!       ├─ preview RPM + sessions ──> await concurrency/pacing permit
//!       │                                  │
//!       │                           reserve session (atomic recheck)
//!       │                                  ├─ race lost: drop permit, rescan
//!       │                                  └─ success: usage gets lease + decision
//!       └─ exhausted ──> local capacity error + retry-after + usage trace
//!
//! selected account ──> auth / review / request preparation ──> upstream start
//!                       fail: leases roll back              reserve/commit RPM,
//!                                                           mark session sent
//! ```
//!
//! A continuation is restricted to its response-owning account before either
//! pass; overflow cannot change its parent or send its response ID elsewhere.

// Borrow the existing route selector's collection types without copying them;
// admission-owned indexes and the rejection set use hashbrown.
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Instant,
};

use axum::{
    http::{HeaderMap, StatusCode},
    response::Response,
};
use llm_access_codex::{request::is_responses_inference_path, types::PreparedGatewayRequest};
use llm_access_core::store::{is_terminal_codex_auth_error, ProviderCodexRoute};
use serde_json::{json, Value};

use super::{
    codex_capacity::{CapacityRejection, CodexSessionCapacity, SessionClass, SessionInput},
    errors::codex_surface_error_response_with_code,
    route_selection::{
        codex_model_overload_for_route, select_codex_route_with_account_permit,
        CodexRouteSelectionContext, CodexRouteSelectionDiagnostics,
    },
    usage_meta::{append_routing_diagnostic_event, merge_routing_diagnostics_json},
    CodexAccountCooldowns, LimitPermit, ProviderUsageMetadata, RequestLimiter, RpmLimiter,
};

pub(super) fn session_input(
    owner: &str,
    prepared: &PreparedGatewayRequest,
    headers: &HeaderMap,
) -> Option<SessionInput> {
    if !is_responses_inference_path(prepared.upstream_path.split('?').next().unwrap_or_default())
        && prepared.upstream_path.split('?').next() != Some("/v1/responses/compact")
    {
        return None;
    }
    let body = serde_json::from_slice::<Value>(&prepared.request_body).ok()?;
    let metadata = body.get("client_metadata");
    let turn = metadata
        .and_then(|value| value.get("x-codex-turn-metadata"))
        .and_then(Value::as_str)
        .or_else(|| {
            headers
                .get("x-codex-turn-metadata")
                .and_then(|value| value.to_str().ok())
        })
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let root = metadata
        .and_then(|value| value.get("session_id"))
        .and_then(Value::as_str)
        .or_else(|| turn.as_ref()?.get("session_id")?.as_str())
        .or_else(|| {
            headers
                .get("session-id")
                .or_else(|| headers.get("session_id"))
                .and_then(|value| value.to_str().ok())
        })
        .or(prepared.resolved_session_id.as_deref())
        .or(prepared.upstream_session_id.as_deref())?;
    Some(SessionInput {
        class: SessionClass::Ordinary,
        owner: owner.to_string(),
        root: root.to_string(),
        thread: prepared
            .affinity_thread_id
            .as_deref()
            .unwrap_or(root)
            .to_string(),
        parent: prepared.affinity_parent_thread_id.clone(),
        continuation: body
            .get("previous_response_id")
            .and_then(Value::as_str)
            .is_some_and(|value| !value.is_empty()),
        previous_response_id: body
            .get("previous_response_id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_string),
        mountable: headers.get("x-openai-subagent").is_none()
            && metadata
                .and_then(|metadata| metadata.get("x-openai-subagent"))
                .is_none()
            && turn
                .as_ref()
                .and_then(|turn| turn.get("subagent_kind"))
                .is_none_or(Value::is_null)
            && prepared.upstream_path.split('?').next() == Some("/v1/responses"),
    })
}

pub(super) struct CapacityRoutingContext<'a> {
    pub limiter: &'a Arc<RequestLimiter>,
    pub rpm: &'a RpmLimiter,
    pub rpm_exempt: bool,
    pub sessions: &'a Arc<CodexSessionCapacity>,
    pub cooldowns: &'a Arc<CodexAccountCooldowns>,
    pub routes: &'a [ProviderCodexRoute],
    pub failed: &'a HashSet<String>,
    pub preferred: Option<&'a str>,
    pub session_counts: Option<&'a HashMap<String, usize>>,
    pub selection: CodexRouteSelectionContext<'a>,
    pub input: Option<&'a SessionInput>,
    pub meta: &'a mut ProviderUsageMetadata,
}

pub(super) fn capture_account_capacity(
    meta: &mut ProviderUsageMetadata,
    route: &ProviderCodexRoute,
    rpm: &RpmLimiter,
    rpm_exempt: bool,
) {
    merge_routing_diagnostics_json(meta, &json!({"codex_account_capacity": {
        "account": route.account_name,
        "rpm": rpm.snapshot(&format!("codex:{}", route.rpm_identity), route.account_request_rpm_limit, Instant::now()),
        "sessions": meta.session_lease.as_ref().map(|lease| lease.snapshot(route.session_capacity)),
        "session_capacity": route.session_capacity,
        "includes_current_reservation": !rpm_exempt,
        "rpm_exempt": rpm_exempt,
    }}).to_string());
}

pub(super) async fn select_capacity_route(
    context: CapacityRoutingContext<'_>,
) -> Result<(ProviderCodexRoute, LimitPermit, CodexRouteSelectionDiagnostics), Response> {
    let CapacityRoutingContext {
        limiter,
        rpm,
        rpm_exempt,
        sessions,
        cooldowns,
        routes,
        failed,
        preferred,
        session_counts,
        selection,
        input,
        meta,
    } = context;
    merge_routing_diagnostics_json(meta, &json!({"codex_rpm_exempt":rpm_exempt}).to_string());
    sessions.register_routes(routes);
    let mut routes = routes.to_vec();
    sessions.normalize_routes(&mut routes);
    let routes = routes.as_slice();
    meta.session_lease = None;
    if input.is_none()
        && routes
            .iter()
            .any(|route| route.session_capacity.max_root_sessions > 0)
        && (is_responses_inference_path(selection.endpoint.split('?').next().unwrap_or_default())
            || selection.endpoint.split('?').next() == Some("/v1/responses/compact")
            || selection.endpoint.ends_with("/chat/completions")
            || selection.endpoint.ends_with("/messages"))
    {
        return Err(capacity_rejection_response(
            selection.endpoint,
            CapacityRejection {
                reason: "session_identity_required",
                roots_used: 0,
                root_limit: 0,
                retry_after_ms: 1,
            },
            meta,
        ));
    }

    let Some(input) = input.filter(|input| {
        input.class == SessionClass::InternalReview
            || routes
                .iter()
                .any(|route| route.session_capacity.max_root_sessions > 0)
            || sessions.bound_identity(input).is_some()
    }) else {
        return select_codex_route_with_account_permit(
            limiter,
            cooldowns,
            routes,
            failed,
            preferred,
            session_counts,
            selection,
        )
        .await;
    };
    let bound = if input.continuation {
        sessions.continuation_identity(input)
    } else {
        sessions.bound_identity(input)
    };
    // A continuation can only use the account that owns its recorded thread.
    // Restrict the candidate set itself so cooldown/error fallbacks cannot
    // accidentally send a previous_response_id to another account.
    let pinned_routes;
    let routes = if input.continuation {
        let Some(identity) = &bound else {
            return Err(capacity_rejection_response(
                selection.endpoint,
                CapacityRejection {
                    reason: "session_continuation_unbound",
                    roots_used: 0,
                    root_limit: 0,
                    retry_after_ms: 1,
                },
                meta,
            ));
        };
        pinned_routes = routes
            .iter()
            .filter(|route| {
                route.rpm_identity == *identity && !failed.contains(&route.account_name)
            })
            .cloned()
            .collect::<Vec<_>>();
        if pinned_routes.is_empty() {
            return Err(capacity_rejection_response(
                selection.endpoint,
                CapacityRejection {
                    reason: "session_continuation_account_unavailable",
                    roots_used: 0,
                    root_limit: 0,
                    retry_after_ms: 1000,
                },
                meta,
            ));
        }
        pinned_routes.as_slice()
    } else {
        routes
    };
    let preferred = bound
        .as_ref()
        .and_then(|identity| routes.iter().find(|route| route.rpm_identity == *identity))
        .map(|route| route.account_name.as_str())
        .or(preferred);
    let mut rejected = hashbrown::HashSet::new();
    let mut last_rejection = None;
    // A normal pass visits every healthy candidate before any synthetic child.
    for overflow in [false, true] {
        loop {
            let now = Instant::now();
            let mut candidates = Vec::new();
            for route in routes {
                if failed.contains(&route.account_name) || rejected.contains(&route.rpm_identity) {
                    continue;
                }
                if input.continuation
                    && bound
                        .as_ref()
                        .is_some_and(|identity| route.rpm_identity != *identity)
                {
                    continue;
                }
                if route
                    .cached_error_message
                    .as_deref()
                    .is_some_and(is_terminal_codex_auth_error)
                    || cooldowns
                        .cooldown_for_account(&route.account_name)
                        .is_some()
                    || selection
                        .limit_ids_by_account
                        .get(&route.account_name)
                        .is_some_and(|limit| {
                            cooldowns
                                .cooldown_for_limit(&route.account_name, limit)
                                .is_some()
                        })
                    || codex_model_overload_for_route(cooldowns, route, selection.requested_model)
                        .is_some()
                {
                    continue;
                }
                let rpm_state = rpm.snapshot(
                    &format!("codex:{}", route.rpm_identity),
                    route.account_request_rpm_limit,
                    now,
                );
                if !rpm_exempt && rpm_state.observed >= rpm_state.limit {
                    append_routing_diagnostic_event(
                        meta,
                        "codex_session_events",
                        json!({"account": route.account_name, "decision": "skip", "phase": if overflow { "subagent_fallback" } else { "normal" }, "reason": "account_rpm_limit", "rpm": rpm_state}),
                    );
                    last_rejection = Some(CapacityRejection {
                        reason: "account_rpm_limit_exceeded",
                        roots_used: 0,
                        root_limit: route.session_capacity.max_root_sessions,
                        retry_after_ms: rpm_state.retry_after_ms.max(1),
                    });
                    continue;
                }
                match sessions.preview(route, input, overflow, now) {
                    Ok(()) => candidates.push(route.clone()),
                    Err(rejection) => {
                        append_routing_diagnostic_event(
                            meta,
                            "codex_session_events",
                            json!({"account": route.account_name, "decision": "skip", "phase": if overflow { "subagent_fallback" } else { "normal" }, "capacity": rejection, "rpm": rpm_state}),
                        );
                        last_rejection = Some(rejection);
                    },
                }
            }
            if candidates.is_empty() {
                break;
            }
            let selected = select_codex_route_with_account_permit(
                limiter,
                cooldowns,
                &candidates,
                failed,
                preferred,
                session_counts,
                CodexRouteSelectionContext {
                    endpoint: selection.endpoint,
                    limit_ids_by_account: selection.limit_ids_by_account,
                    requested_model: selection.requested_model,
                },
            )
            .await;
            let (route, permit, diagnostics) = match selected {
                Ok(value) => value,
                Err(response) => return Err(response),
            };
            match sessions.reserve(&route, input, overflow, Instant::now()) {
                Ok(lease) => {
                    if let Some(lease) = &lease {
                        let snapshot = sessions.snapshot(
                            &route.rpm_identity,
                            route.session_capacity,
                            Instant::now(),
                        );
                        let event = json!({"account": route.account_name, "decision": lease.decision, "session_class": input.class, "rpm_exempt": rpm_exempt, "previous_account": preferred, "client_session_id": input.root, "client_thread_id": input.thread, "assignment": lease.assignment, "capacity": snapshot, "limits": route.session_capacity, "rpm": rpm.snapshot(&format!("codex:{}", route.rpm_identity), route.account_request_rpm_limit, Instant::now())});
                        append_routing_diagnostic_event(
                            meta,
                            "codex_session_events",
                            event.clone(),
                        );
                        merge_routing_diagnostics_json(
                            meta,
                            &json!({"codex_session_capacity": event}).to_string(),
                        );
                    }
                    meta.session_lease = lease;
                    return Ok((route, permit, diagnostics));
                },
                Err(rejection) => {
                    // Another request consumed capacity between preview and reservation.
                    // Release the concurrency permit and rescan without consuming RPM.
                    drop(permit);
                    rejected.insert(route.rpm_identity);
                    last_rejection = Some(rejection);
                },
            }
        }
        rejected.clear();
    }
    if let Some(rejection) = last_rejection {
        return Err(capacity_rejection_response(selection.endpoint, rejection, meta));
    }
    // Preserve the established cooldown/auth failure diagnostics when capacity
    // was not the reason that no route could be used.
    select_codex_route_with_account_permit(
        limiter,
        cooldowns,
        routes,
        failed,
        preferred,
        session_counts,
        selection,
    )
    .await
}

pub(super) fn capacity_rejection_response(
    endpoint: &str,
    rejection: CapacityRejection,
    meta: &mut ProviderUsageMetadata,
) -> Response {
    let status = match rejection.reason {
        "session_continuation_unbound" => StatusCode::CONFLICT,
        "session_identity_required" => StatusCode::BAD_REQUEST,
        _ => StatusCode::TOO_MANY_REQUESTS,
    };
    meta.capture_error_class(rejection.reason);
    let message = format!(
        "{}: no eligible Codex account capacity; retry after {} ms",
        rejection.reason, rejection.retry_after_ms
    );
    super::usage_meta::capture_error_message(meta, &message);
    append_routing_diagnostic_event(
        meta,
        "codex_session_events",
        json!({"decision": "reject", "capacity": rejection}),
    );
    let mut response =
        codex_surface_error_response_with_code(endpoint, status, &message, Some(rejection.reason));
    response.headers_mut().insert(
        "retry-after",
        (rejection.retry_after_ms.div_ceil(1000).max(1))
            .to_string()
            .parse()
            .expect("retry seconds"),
    );
    response.extensions_mut().insert(rejection);
    response
}

/// Exempt requests do not reserve or commit a start. The real account window
/// remains available for diagnostics and for other keys sharing this account.
pub(super) fn reserve_account_rpm(
    rpm: &RpmLimiter,
    scope: &str,
    limit: u64,
    exempt: bool,
    now: Instant,
) -> Result<Option<super::RpmReservation>, super::RpmLimitRejection> {
    if exempt {
        Ok(None)
    } else {
        rpm.try_reserve(scope, limit, now).map(Some)
    }
}

/// Project each attempt from its original client request. Session admission may
/// supply a mounted identity; disabling capacity must not disable account
/// isolation. Only typed identity fields are retained in the usage summary.
pub(super) fn project_account_identity(
    prepared: &mut PreparedGatewayRequest,
    headers: &HeaderMap,
    route: &ProviderCodexRoute,
    owner: &str,
    input: Option<&SessionInput>,
    meta: &mut ProviderUsageMetadata,
    sessions: &CodexSessionCapacity,
) -> llm_access_codex::error::CodexGatewayResult<()> {
    use llm_access_codex::request::{codex_account_node_id, CodexAccountSessionIdentity};
    let assignment = meta
        .session_lease
        .as_ref()
        .map(|lease| lease.assignment.clone())
        .or_else(|| {
            input.map(|input| CodexAccountSessionIdentity {
                session_id: codex_account_node_id(&route.rpm_identity, owner, &input.root),
                thread_id: codex_account_node_id(&route.rpm_identity, owner, &input.thread),
                parent_thread_id: input
                    .parent
                    .as_ref()
                    .map(|parent| codex_account_node_id(&route.rpm_identity, owner, parent)),
                synthetic_subagent: false,
            })
        });
    let Some(assignment) = assignment else {
        return Ok(());
    };
    llm_access_codex::request::apply_account_session_identity(
        prepared,
        headers,
        &assignment,
        &route.rpm_identity,
        owner,
    )?;
    let previous = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|diagnostics| {
            diagnostics
                .get("codex_identity_projection")
                .and_then(|value| value.get("account"))
                .or_else(|| {
                    diagnostics
                        .get("codex_session_capacity")?
                        .get("previous_account")
                })?
                .as_str()
                .map(str::to_string)
        });
    let mut body: Value =
        serde_json::from_slice(&prepared.request_body).expect("validated projected request");
    let body_token = body
        .get("client_metadata")
        .and_then(|metadata| metadata.get("x-codex-turn-state"))
        .and_then(Value::as_str);
    let header_token = headers
        .get("x-codex-turn-state")
        .and_then(|value| value.to_str().ok());
    for token in [body_token, header_token].into_iter().flatten() {
        prepared.strip_account_bound_turn_state |=
            sessions.foreign_turn_state(owner, token, &route.rpm_identity, previous.as_deref());
    }
    if prepared.strip_account_bound_turn_state {
        if let Some(metadata) = body
            .get_mut("client_metadata")
            .and_then(Value::as_object_mut)
        {
            metadata.remove("x-codex-turn-state");
        }
        prepared.request_body = serde_json::to_vec(&body).expect("projected request").into();
    }
    let fields = prepared
        .account_identity_restore_map
        .iter()
        .filter_map(|(key, original)| {
            let (field, mapped) = key.split_once(':')?;
            Some(json!({"field":field, "client":original, "upstream":mapped}))
        })
        .collect::<Vec<_>>();
    let event = json!({
        "decision":"identity_projection", "account":route.account_name,
        "previous_account":previous,
        "account_changed":previous.as_deref().is_some_and(|name| name != route.account_name),
        "assignment":assignment, "fields":fields,
        "installation_id":route.installation_id,
        "echo_policy":"restore_typed_identity_fields",
        "turn_state_dropped":prepared.strip_account_bound_turn_state,
    });
    append_routing_diagnostic_event(meta, "codex_session_events", event.clone());
    merge_routing_diagnostics_json(meta, &json!({"codex_identity_projection":event}).to_string());
    Ok(())
}
