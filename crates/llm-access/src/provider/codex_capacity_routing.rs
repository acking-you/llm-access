//! Shared HTTP/WebSocket account admission and its request-level explanation.
//!
//! ```text
//! client session + key ──> existing/response binding ──> preferred/pinned account
//!                                    │
//! all eligible accounts ─────────────┘  reuse a binding/native family, otherwise
//!                                       prefer a same-key child, then a new root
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
//! A continuation is restricted to its response-owning account before
//! admission; mounting cannot change its parent or send its response ID
//! elsewhere.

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
use llm_access_core::store::ProviderCodexRoute;
use serde_json::{json, Value};

use super::{
    codex_capacity::{CapacityRejection, CodexSessionCapacity, SessionClass, SessionInput},
    errors::codex_surface_error_response_with_code,
    route_selection::{CodexRouteSelectionContext, CodexRouteSelectionDiagnostics},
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
    pub store: &'a dyn llm_access_core::store::ControlStore,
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
        store,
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
    if input.is_some() {
        restore_session_identities(sessions, store, meta, selection.endpoint).await?;
    }
    let Some(input) = input else {
        return super::codex_admission::admit(
            super::codex_admission::AdmissionRequest {
                limiter,
                rpm,
                rpm_exempt,
                cooldowns,
                routes,
                failed,
                preferred,
                session_counts,
                selection,
            },
            meta,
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
    let mut failed = failed.clone();
    loop {
        let (route, permit, diagnostics) = super::codex_admission::admit(
            super::codex_admission::AdmissionRequest {
                limiter,
                rpm,
                rpm_exempt,
                cooldowns,
                routes,
                failed: &failed,
                preferred,
                session_counts,
                selection: CodexRouteSelectionContext {
                    endpoint: selection.endpoint,
                    limit_ids_by_account: selection.limit_ids_by_account,
                    requested_model: selection.requested_model,
                },
            },
            meta,
        )
        .await?;
        let mut ids = sessions.identities.scope();
        let identity_result = async {
            sessions.seed_bound_identity_nodes(&mut ids, &route.rpm_identity, input, None)?;
            llm_access_codex::request::CodexAccountSessionIdentity::allocate(
                &mut ids,
                &route.rpm_identity,
                &input.owner,
                &input.root,
                &input.thread,
                input.parent.as_deref(),
            )?;
            ids.persist(store).await?;
            Ok::<(), llm_access_codex::error::CodexGatewayError>(())
        }
        .await;
        if let Err(error) = identity_result {
            meta.capture_error_class("identity_persistence_failed");
            return Err(codex_surface_error_response_with_code(
                selection.endpoint,
                error.status,
                &error.message,
                Some("identity_persistence_failed"),
            ));
        }
        match sessions.reserve_with_identities(&route, input, Instant::now(), &mut ids) {
            Ok(lease) => {
                if let Some(lease) = &lease {
                    if let Some(rotation) = &lease.rotation {
                        append_routing_diagnostic_event(
                            meta,
                            "codex_session_events",
                            json!({"account":route.account_name,"decision":"draining_root","phase":"session_rotation","rotation":rotation}),
                        );
                    }
                    let snapshot = sessions.snapshot(
                        &route.rpm_identity,
                        route.session_capacity,
                        Instant::now(),
                    );
                    let event = json!({"account": route.account_name, "decision": lease.decision,
                        "session_class": input.class, "rpm_exempt": rpm_exempt, "previous_account": preferred,
                        "client_session_id": input.root, "client_thread_id": input.thread,
                        "assignment": lease.assignment, "capacity": snapshot, "limits": route.session_capacity,
                        "rpm": rpm.snapshot(&format!("codex:{}", route.rpm_identity), route.account_request_rpm_limit, Instant::now())});
                    append_routing_diagnostic_event(meta, "codex_session_events", event.clone());
                    merge_routing_diagnostics_json(
                        meta,
                        &json!({"codex_session_capacity": event}).to_string(),
                    );
                }
                meta.session_lease = lease;
                return Ok((route, permit, diagnostics));
            },
            Err(rejection) => {
                drop(permit);
                // Only continuation ownership and the bounded internal-review
                // cache can reject a binding. Ordinary packing always expands.
                append_routing_diagnostic_event(
                    meta,
                    "codex_session_events",
                    json!({"account": route.account_name, "decision": "skip", "phase": "session_binding", "capacity": rejection}),
                );
                failed.insert(route.account_name);
                if routes
                    .iter()
                    .all(|route| failed.contains(&route.account_name))
                {
                    return Err(capacity_rejection_response(selection.endpoint, rejection, meta));
                }
            },
        }
    }
}

pub(super) fn capacity_rejection_response(
    endpoint: &str,
    rejection: CapacityRejection,
    meta: &mut ProviderUsageMetadata,
) -> Response {
    let status = match rejection.reason {
        "session_continuation_unbound" => StatusCode::CONFLICT,
        _ => StatusCode::TOO_MANY_REQUESTS,
    };
    meta.capture_error_class(rejection.reason);
    let message = format!(
        "{}: no eligible Codex account capacity; retry after {} ms",
        rejection.reason, rejection.retry_after_ms
    );
    super::usage_meta::capture_error_message(meta, &message);
    let phase = "session_binding";
    append_routing_diagnostic_event(
        meta,
        "codex_session_events",
        json!({"decision": "reject", "phase": phase, "reason": rejection.reason, "capacity": rejection}),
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

/// Restore before allocating any UUID, including generic/fallback requests.
pub(super) async fn restore_session_identities(
    sessions: &Arc<CodexSessionCapacity>,
    store: &dyn llm_access_core::store::ControlStore,
    meta: &mut ProviderUsageMetadata,
    endpoint: &str,
) -> Result<(), Response> {
    if let Err(error) = sessions.restore(store).await {
        tracing::warn!(%error, "Codex session restore failed");
        merge_routing_diagnostics_json(
            meta,
            &json!({"codex_session_persistence": sessions.persistence_status()}).to_string(),
        );
        let code = "session_restore_failed";
        let message = "Codex session identities could not be restored";
        meta.capture_error_class(code);
        super::usage_meta::capture_error_message(meta, message);
        append_routing_diagnostic_event(
            meta,
            "codex_session_events",
            json!({"decision":"reject","phase":"session_restore","reason":code}),
        );
        let mut response = codex_surface_error_response_with_code(
            endpoint,
            StatusCode::INTERNAL_SERVER_ERROR,
            message,
            Some(code),
        );
        response
            .extensions_mut()
            .insert(super::codex_admission::AdmissionRejection);
        return Err(response);
    }
    merge_routing_diagnostics_json(
        meta,
        &json!({"codex_session_persistence": sessions.persistence_status()}).to_string(),
    );
    Ok(())
}

/// Project each attempt from its original client request. Session admission may
/// supply a mounted identity; disabling capacity must not disable account
/// isolation. Only typed identity fields are retained in the usage summary.
pub(super) async fn project_account_identity(
    prepared: &mut PreparedGatewayRequest,
    headers: &HeaderMap,
    route: &ProviderCodexRoute,
    input: Option<&SessionInput>,
    meta: &mut ProviderUsageMetadata,
    sessions: &Arc<CodexSessionCapacity>,
    store: &dyn llm_access_core::store::ControlStore,
) -> llm_access_codex::error::CodexGatewayResult<()> {
    use llm_access_codex::request::CodexAccountSessionIdentity;
    let Some(owner) = input.map(|input| input.owner.as_str()) else {
        return Ok(());
    };
    let mut ids = sessions.identities.scope();
    if let Some(input) = input {
        sessions.seed_bound_identity_nodes(
            &mut ids,
            &route.rpm_identity,
            input,
            prepared.forked_from_thread_id.as_deref(),
        )?;
    }
    let assignment = meta
        .session_lease
        .as_ref()
        .map(|lease| lease.assignment.clone())
        .map(Ok)
        .or_else(|| {
            input.map(|input| {
                CodexAccountSessionIdentity::allocate(
                    &mut ids,
                    &route.rpm_identity,
                    owner,
                    &input.root,
                    &input.thread,
                    input.parent.as_deref(),
                )
            })
        })
        .transpose()?;
    let Some(mut assignment) = assignment else {
        return Ok(());
    };
    if let Some(input) = input.filter(|_| meta.session_lease.is_some()) {
        // Sent bindings outlive LRU eviction and are authoritative after restore.
        if !assignment.synthetic_subagent && input.parent.is_none() {
            ids.seed_node(&route.rpm_identity, owner, &input.root, &assignment.session_id)?;
        }
        ids.seed_node(&route.rpm_identity, owner, &input.thread, &assignment.thread_id)?;
        if let (Some(parent), Some(mapped)) = (&input.parent, &assignment.parent_thread_id) {
            ids.seed_node(&route.rpm_identity, owner, parent, mapped)?;
        }
    }
    let original = prepared.clone();
    let (mut projected, mut ids) = project_identity_body(
        original.clone(),
        headers.clone(),
        assignment.clone(),
        route.rpm_identity.clone(),
        owner.to_string(),
        ids,
    )
    .await?;
    if ids.persist(store).await? {
        // A cold cache or concurrent writer can resolve to an existing UUID.
        // Rebuild from the original using the same canonical request scope.
        if let Some(input) = input.filter(|_| meta.session_lease.is_none()) {
            assignment = CodexAccountSessionIdentity::allocate(
                &mut ids,
                &route.rpm_identity,
                owner,
                &input.root,
                &input.thread,
                input.parent.as_deref(),
            )?;
        }
        (projected, _) = project_identity_body(
            original,
            headers.clone(),
            assignment.clone(),
            route.rpm_identity.clone(),
            owner.to_string(),
            ids,
        )
        .await?;
    }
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
    let sessions = Arc::clone(sessions);
    let previous_account = previous.clone();
    let account = route.rpm_identity.clone();
    let owner = owner.to_string();
    let header_token = headers
        .get("x-codex-turn-state")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    *prepared = super::codex_dispatch::cpu::run(move || {
        let mut body: Value =
            serde_json::from_slice(&projected.request_body).expect("validated projected request");
        let body_token = body
            .get("client_metadata")
            .and_then(|metadata| metadata.get("x-codex-turn-state"))
            .and_then(Value::as_str);
        for token in [body_token, header_token.as_deref()].into_iter().flatten() {
            projected.strip_account_bound_turn_state |=
                sessions.foreign_turn_state(&owner, token, &account, previous_account.as_deref());
        }
        if projected.strip_account_bound_turn_state {
            if let Some(metadata) = body
                .get_mut("client_metadata")
                .and_then(Value::as_object_mut)
            {
                metadata.remove("x-codex-turn-state");
            }
            projected.request_body = serde_json::to_vec(&body).expect("projected request").into();
        }
        projected
    })
    .await?;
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

/// Keep large body traversal off the async scheduler. The owned scope survives
/// both blocking workers and the ledger await without holding a cache lock.
async fn project_identity_body(
    mut prepared: PreparedGatewayRequest,
    headers: HeaderMap,
    assignment: llm_access_codex::request::CodexAccountSessionIdentity,
    account: String,
    owner: String,
    mut ids: llm_access_codex::request::CodexIdentityScope,
) -> llm_access_codex::error::CodexGatewayResult<(
    PreparedGatewayRequest,
    llm_access_codex::request::CodexIdentityScope,
)> {
    super::codex_dispatch::cpu::run(move || {
        llm_access_codex::request::apply_account_session_identity(
            &mut prepared,
            &headers,
            &assignment,
            &account,
            &owner,
            &mut ids,
        )?;
        Ok((prepared, ids))
    })
    .await?
}
