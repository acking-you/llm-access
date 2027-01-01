//! Account affinity is the first cache hint; known warm prefixes are the next.
//! Wait for temporary local contention before allowing account/pool fallback.
use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{http::StatusCode, response::Response};
use llm_access_core::store::ProviderKiroRoute;
use llm_access_kiro::{
    cache_sim::{
        KiroCacheSimulationConfig, KiroCacheSimulationMode, KiroCacheSimulator,
        RuntimePromptProjection,
    },
    canonical::{generate, Conversation},
    scheduler::{KiroRequestLease, KiroRequestScheduler},
};
use serde_json::json;

use super::{
    kiro_error::kiro_json_error,
    kiro_session_affinity::{scoped_hash, KiroSessionAffinity},
    route_selection::{
        select_kiro_route_with_account_permit, KiroSelectionPolicy, SessionAdmission,
    },
    ProviderUsageMetadata,
};
use crate::kiro_latency::KiroLatencyRanker;

/// The two historical cache formats are hashes for routing only. Compute
/// them once before taking the affinity lock, even when a request changes
/// accounts repeatedly.
pub(super) struct CacheHints {
    pub model: String,
    pub projections: [RuntimePromptProjection; 2],
}

impl CacheHints {
    pub(super) fn from_canonical(request: &Conversation) -> Self {
        let projections = [false, true].map(|top_level| {
            let state = generate::project(request, top_level, None);
            RuntimePromptProjection::from_request(
                &state,
                if top_level { request.instructions.as_deref() } else { None },
            )
        });
        Self {
            model: request.model.clone(),
            projections,
        }
    }
}

pub(super) struct CacheRouter<'a> {
    pub affinity: &'a KiroSessionAffinity,
    pub scheduler: &'a Arc<KiroRequestScheduler>,
    pub ranker: &'a KiroLatencyRanker,
    pub simulator: Option<&'a KiroCacheSimulator>,
    pub rpm: Option<&'a super::RpmLimiter>,
}

pub(super) struct CacheRouteInput<'a> {
    pub low_load: bool,
    pub key_id: &'a str,
    pub root: &'a str,
    pub model: &'a str,
    pub routes: &'a [ProviderKiroRoute],
    pub failed: &'a HashSet<String>,
    pub groups: Option<&'a HashSet<String>>,
    pub conversion: Option<&'a CacheHints>,
    /// MCP may reuse the main session's owner, but must never replace it.
    pub auxiliary: bool,
}

fn wait_budget() -> Duration {
    Duration::from_millis(
        std::env::var("LLM_ACCESS_KIRO_AFFINITY_WAIT_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(30_000)
            .clamp(1, 300_000),
    )
}

fn simulation_config(route: &ProviderKiroRoute) -> KiroCacheSimulationConfig {
    KiroCacheSimulationConfig {
        mode: KiroCacheSimulationMode::PrefixTree,
        prefix_cache_max_tokens: route.prefix_cache_max_tokens,
        prefix_cache_entry_ttl: Duration::from_secs(route.prefix_cache_entry_ttl_seconds),
        conversation_anchor_max_entries: route.conversation_anchor_max_entries as usize,
        conversation_anchor_ttl: Duration::from_secs(route.conversation_anchor_ttl_seconds),
    }
}

impl CacheRouter<'_> {
    pub(super) async fn select(
        &self,
        input: CacheRouteInput<'_>,
        meta: &mut ProviderUsageMetadata,
    ) -> Result<(ProviderKiroRoute, KiroRequestLease), Response> {
        let budget =
            meta.kiro_level_retries
                .first_output_deadline()
                .map_or_else(wait_budget, |deadline| {
                    wait_budget()
                        .min(deadline.saturating_duration_since(tokio::time::Instant::now()))
                });
        self.select_with_budget(input, meta, budget).await
    }

    pub(super) async fn select_with_budget(
        &self,
        input: CacheRouteInput<'_>,
        meta: &mut ProviderUsageMetadata,
        budget: Duration,
    ) -> Result<(ProviderKiroRoute, KiroRequestLease), Response> {
        let started = Instant::now();
        let preferred_budget = budget.min(Duration::from_secs(2));
        let model_id = input
            .conversion
            .map_or(input.model, |hints| hints.model.as_str());
        let root_hash = scoped_hash(&[input.key_id, input.root]);
        let session =
            (!input.auxiliary && !meta.kiro_classifier_request).then(|| SessionAdmission {
                root: &root_hash,
                full: Default::default(),
            });
        let binding_key = KiroSessionAffinity::binding_key(input.key_id, input.root, model_id);
        // A new session cannot race another first request between lookup and
        // reservation. The lock is released before network generation begins.
        let _lock = tokio::time::timeout(budget, self.affinity.lock(&binding_key)).await.map_err(|_| {
            record(meta, json!({"decision":"session_queue_timeout", "wait_ms":started.elapsed().as_millis(), "root_hash":scoped_hash(&[input.key_id, input.root])}));
            kiro_json_error(StatusCode::TOO_MANY_REQUESTS, "rate_limit_error", "Kiro session is busy; affinity wait budget exhausted")
        })?;
        let mut persistence_error = None;
        let mut binding = match self.affinity.binding(&binding_key).await {
            Ok(binding) => binding,
            Err(_) => {
                persistence_error = Some("read_failed");
                self.affinity.local_binding(&binding_key)
            },
        };
        let original_account = binding.as_ref().map(|binding| binding.account.clone());
        let original_identity = binding
            .as_ref()
            .map(|binding| binding.routing_identity.clone());
        let projections = input.conversion.map(|hints| &hints.projections);
        let counts =
            (binding.is_none() && !input.low_load).then(|| self.affinity.account_session_counts());
        let mut cas_conflicts = 0;
        loop {
            let in_group = |route: &ProviderKiroRoute| {
                input
                    .groups
                    .is_none_or(|group| group.is_empty() || group.contains(&route.account_name))
            };
            let eligible = |route: &&ProviderKiroRoute| {
                !input.failed.contains(&route.account_name) && in_group(route)
            };
            let scores = input
                .routes
                .iter()
                .filter(eligible)
                .map(|route| {
                    let tokens = match (self.simulator, projections) {
                        (Some(simulator), Some(projections)) => projections
                            .iter()
                            .map(|projection| {
                                simulator
                                    .match_prefix_from_runtime_projection(
                                        &projection
                                            .clone()
                                            .with_cache_scope(&route.routing_identity, model_id),
                                        simulation_config(route),
                                        Instant::now(),
                                    )
                                    .matched_tokens
                            })
                            .max()
                            .unwrap_or(0),
                        _ => 0,
                    };
                    (route, tokens)
                })
                .collect::<Vec<_>>();
            let bound = binding
                .as_ref()
                .and_then(|binding| {
                    input
                        .routes
                        .iter()
                        .find(|route| route.routing_identity == binding.routing_identity)
                })
                .filter(|route| eligible(route));
            let warm = scores
                .iter()
                .filter(|(_, tokens)| *tokens > 0)
                .max_by(|(left, left_tokens), (right, right_tokens)| {
                    left_tokens
                        .cmp(right_tokens)
                        .then_with(|| right.account_name.cmp(&left.account_name))
                })
                .map(|(route, _)| *route);
            let preferred = bound.or(warm);
            let mut fallback_reason = match (&binding, bound) {
                (Some(binding), None) if input.failed.contains(&binding.account) => {
                    Some("account_failed")
                },
                (Some(_), None) => Some("account_ineligible_for_model_or_group"),
                _ => None,
            };
            let mut acquired = None;
            if let Some(route) = preferred {
                loop {
                    let remaining = preferred_budget.saturating_sub(started.elapsed());
                    if let Some(slot) = session.as_ref() {
                        if self
                            .scheduler
                            .session_full_for(&route.routing_identity, slot.root)
                        {
                            slot.mark_full(&route.routing_identity);
                            fallback_reason = Some("session_pool_full");
                            break;
                        }
                    }
                    if let Some(key) = super::errors::proxy_cooldown_key_for_route(route) {
                        if self.scheduler.proxy_cooldown_snapshot().contains_key(&key) {
                            fallback_reason = Some("proxy_cooldown");
                            break;
                        }
                    }
                    if self
                        .scheduler
                        .cooldown_for_account(&route.routing_identity)
                        .is_some()
                    {
                        // Upstream throttling is not local contention. Keep
                        // its cooldown intact and try another eligible account
                        // instead of waiting to send the next burst to this
                        // one.
                        fallback_reason = Some("account_cooldown");
                        break;
                    }
                    if let Some(rpm) = self.rpm {
                        let wait = Duration::from_millis(
                            rpm.snapshot(
                                &format!("kiro:{}", route.routing_identity),
                                route.account_request_rpm_limit,
                                Instant::now(),
                            )
                            .retry_after_ms,
                        );
                        if !wait.is_zero() {
                            if wait <= remaining && !remaining.is_zero() {
                                self.scheduler
                                    .wait_for_available(Some(wait.min(Duration::from_millis(250))))
                                    .await;
                                continue;
                            }
                            fallback_reason = Some("account_rpm_exceeds_wait_budget");
                            break;
                        }
                    }
                    match self.scheduler.try_acquire_for_session(
                        &route.routing_identity,
                        route.account_request_max_concurrency.unwrap_or(
                            llm_access_core::store::DEFAULT_KIRO_CHANNEL_MAX_CONCURRENCY,
                        ),
                        route.account_request_min_start_interval_ms.unwrap_or(
                            llm_access_core::store::DEFAULT_KIRO_CHANNEL_MIN_START_INTERVAL_MS,
                        ),
                        started,
                        session.as_ref().map(|s| s.root),
                    ) {
                        Ok(permit) => {
                            acquired = Some((route.clone(), permit));
                            break;
                        },
                        Err(throttle) if throttle.reason == "session_pool_full" => {
                            if let Some(s) = &session {
                                s.mark_full(&route.routing_identity);
                            }
                            fallback_reason = Some("session_pool_full");
                            break;
                        },
                        Err(throttle) => {
                            if remaining.is_zero() {
                                fallback_reason = Some("affinity_busy_timeout");
                                break;
                            }
                            self.scheduler
                                .wait_for_available(Some(
                                    throttle
                                        .wait
                                        .unwrap_or(Duration::from_millis(250))
                                        .min(remaining)
                                        .min(Duration::from_millis(250)),
                                ))
                                .await;
                        },
                    }
                }
            }
            // After the preferred account's bounded wait, try every available
            // warm candidate in descending prefix order before any cold one.
            if acquired.is_none() {
                let mut warm_candidates = scores
                    .iter()
                    .filter(|(_, tokens)| *tokens > 0)
                    .collect::<Vec<_>>();
                warm_candidates.sort_by(|(a, at), (b, bt)| {
                    bt.cmp(at).then_with(|| a.account_name.cmp(&b.account_name))
                });
                for (candidate, _) in warm_candidates {
                    if self
                        .scheduler
                        .cooldown_for_account(&candidate.routing_identity)
                        .is_some()
                    {
                        continue;
                    }
                    if super::errors::proxy_cooldown_key_for_route(candidate).is_some_and(|key| {
                        self.scheduler.proxy_cooldown_snapshot().contains_key(&key)
                    }) {
                        continue;
                    }
                    if self.rpm.is_some_and(|rpm| {
                        rpm.snapshot(
                            &format!("kiro:{}", candidate.routing_identity),
                            candidate.account_request_rpm_limit,
                            Instant::now(),
                        )
                        .retry_after_ms
                            > 0
                    }) {
                        continue;
                    }
                    match self.scheduler.try_acquire_for_session(
                        &candidate.routing_identity,
                        candidate.account_request_max_concurrency.unwrap_or(
                            llm_access_core::store::DEFAULT_KIRO_CHANNEL_MAX_CONCURRENCY,
                        ),
                        candidate.account_request_min_start_interval_ms.unwrap_or(
                            llm_access_core::store::DEFAULT_KIRO_CHANNEL_MIN_START_INTERVAL_MS,
                        ),
                        started,
                        session.as_ref().map(|s| s.root),
                    ) {
                        Ok(permit) => {
                            acquired = Some(((*candidate).clone(), permit));
                            break;
                        },
                        Err(err) if err.reason == "session_pool_full" => {
                            if let Some(s) = &session {
                                s.mark_full(&candidate.routing_identity);
                            }
                        },
                        Err(_) => {},
                    }
                }
            }
            let selected = match acquired {
                Some(selected) => Ok(selected),
                None => tokio::time::timeout(
                    budget.saturating_sub(started.elapsed()),
                    select_kiro_route_with_account_permit(
                        self.scheduler,
                        input.routes,
                        input.failed,
                        self.ranker,
                        None,
                        input.groups,
                        KiroSelectionPolicy {
                            low_load: input.low_load,
                            rpm: self.rpm,
                            session_counts: counts.as_ref(),
                            session: session.as_ref(),
                        },
                    ),
                )
                .await
                .unwrap_or_else(|_| {
                    Err(kiro_json_error(
                        StatusCode::TOO_MANY_REQUESTS,
                        "rate_limit_error",
                        "All eligible Kiro accounts are busy",
                    ))
                }),
            };
            let skipped_full = session.as_ref().map_or(0, SessionAdmission::skipped_full);
            if skipped_full > 0 && fallback_reason.is_none() {
                fallback_reason = Some("session_pool_full");
            }
            let (route, permit) = match selected {
                Ok(selected) => selected,
                Err(response) => {
                    record(
                        meta,
                        json!({"decision":"no_available_account", "session_pool_full":skipped_full,"root_hash":root_hash,"previous_account":original_account, "fallback_reason":fallback_reason, "wait_ms":started.elapsed().as_millis(), "persistence_error":persistence_error}),
                    );
                    return Err(response);
                },
            };
            if !input.auxiliary {
                match self
                    .affinity
                    .bind_identity(
                        &binding_key,
                        binding.as_ref(),
                        &route.account_name,
                        &route.routing_identity,
                    )
                    .await
                {
                    Ok(winner) if winner.routing_identity != route.routing_identity => {
                        drop(permit);
                        binding = Some(winner);
                        cas_conflicts += 1;
                        if cas_conflicts < 3 {
                            continue;
                        }
                        record(
                            meta,
                            json!({"decision":"reservation_conflict", "reservation_conflicts":cas_conflicts}),
                        );
                        return Err(kiro_json_error(
                            StatusCode::TOO_MANY_REQUESTS,
                            "rate_limit_error",
                            "Kiro session ownership changed; retry the request",
                        ));
                    },
                    Ok(_) => {},
                    Err(_) => {
                        persistence_error = Some("write_failed");
                        self.affinity.bind_local(
                            &binding_key,
                            &route.account_name,
                            &route.routing_identity,
                        );
                    },
                }
            }
            let estimated = scores
                .iter()
                .find(|(candidate, _)| candidate.account_name == route.account_name)
                .map(|(_, tokens)| *tokens)
                .unwrap_or(0);
            let load = self
                .scheduler
                .load_snapshots([route.routing_identity.as_str()])[0];
            let rpm_load = self.rpm.map(|rpm| {
                rpm.load_snapshots(
                    "kiro:",
                    [(route.routing_identity.as_str(), route.account_request_rpm_limit)],
                    Instant::now(),
                )[0]
            });
            let hit = original_identity.as_deref() == Some(route.routing_identity.as_str());
            record(
                meta,
                json!({
                    "policy":"cache_first", "decision":if hit { "affinity_reused" } else if estimated > 0 { "warm_prefix_selected" } else if original_account.is_some() { "account_fallback" } else { "new_binding" },
                    "root_hash":root_hash, "model":input.model,
                    "session_pool":permit.session().map(|(load,reused)|json!({"occupied":load.occupied,"running":load.running,"limit":load.limit,"idle_seconds":load.idle_seconds,"reused":reused,"skipped_full":skipped_full})), "cache_model":model_id,
                    "affinity_hit":hit, "previous_account":original_account, "selected_account":route.account_name,
                    "fallback_reason":fallback_reason, "wait_ms":started.elapsed().as_millis(), "wait_budget_ms":budget.as_millis(),
                    "preferred_wait_budget_ms":preferred_budget.as_millis(),
                    "estimated_cached_tokens":estimated, "cache_evidence":"account_model_scoped_local_estimate",
                    "persistent":self.affinity.persistent(), "persistence_error":persistence_error,
                    "reservation_conflicts":cas_conflicts, "auxiliary":input.auxiliary,
                    "candidate_count":input.routes.len(), "failed_account_count":input.failed.len(),
                    "cold_selection_policy":if input.low_load { "least_loaded" } else { "pool" },
                    "load_scope":"upstream_identity_process", "load_sample":"after_reservation",
                    "selected_in_flight":load.0, "selected_rpm":rpm_load,
                    "selected_rpm_limit":route.account_request_rpm_limit
                }),
            );
            return Ok((route, permit));
        }
    }
}

fn record(meta: &mut ProviderUsageMetadata, mut value: serde_json::Value) {
    let mut diagnostics = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|json| serde_json::from_str::<serde_json::Value>(json).ok())
        .filter(serde_json::Value::is_object)
        .unwrap_or_else(|| json!({}));
    let previous = &mut diagnostics["kiro_cache_routing"];
    let mut history = previous
        .get_mut("attempts")
        .and_then(serde_json::Value::as_array_mut)
        .map(std::mem::take)
        .unwrap_or_default();
    history.push(value.clone());
    // Leave room for the separate catalog and generation budgets plus
    // affinity conflicts. Never let an unbounded caller grow Usage forever.
    if history.len() > 32 {
        history.remove(0);
    }
    // Keep selection totals once per leg, under the pre-existing packed
    // field. Older workers and rollback readers understand its reference.
    if let Some(selection) = previous.get_mut("catalog_selection") {
        value["catalog_selection"] = selection.take();
    }
    value["attempts"] = serde_json::Value::Array(history);
    *previous = value;
    meta.routing_diagnostics_json = Some(diagnostics.to_string());
}

/// A Sol candidate snapshot excludes accounts *before* the affinity
/// router sees them. Explain the previous owner's absence without guessing.
pub(super) fn annotate_sol_exclusion(
    meta: &mut ProviderUsageMetadata,
    pool: &super::review_pool::SolPool,
) {
    let Some(mut diagnostics) = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
    else {
        return;
    };
    let Some(route) = diagnostics.get_mut("kiro_cache_routing") else { return };
    if route["fallback_reason"] != "account_ineligible_for_model_or_group" {
        return;
    }
    let Some(reason) = route["previous_account"]
        .as_str()
        .and_then(|name| pool.exclusion(name))
    else {
        return;
    };
    route["sol_exclusion"] = json!(reason);
    if let Some(last) = route
        .get_mut("attempts")
        .and_then(serde_json::Value::as_array_mut)
        .and_then(|rows| rows.last_mut())
    {
        last["sol_exclusion"] = json!(reason);
    }
    meta.routing_diagnostics_json = Some(diagnostics.to_string());
}

/// Enrich only the active selection. The next select snapshots this history
/// before replacing the top-level affinity and load fields.
pub(super) fn annotate_selection(meta: &mut ProviderUsageMetadata, fields: serde_json::Value) {
    update_selection(meta, |attempt| {
        if let serde_json::Value::Object(fields) = fields {
            attempt.extend(fields);
        }
    });
}

pub(super) fn annotate_send(
    meta: &mut ProviderUsageMetadata,
    account: &str,
    protocol: super::upstream_protocol::Wire,
    send: usize,
) {
    update_selection(meta, |attempt| {
        if attempt
            .get("selected_account")
            .and_then(serde_json::Value::as_str)
            == Some(account)
        {
            attempt.insert("upstream_protocol".into(), json!(protocol));
            if let Some(sends) = attempt
                .entry("protocol_attempt_ids")
                .or_insert_with(|| json!([]))
                .as_array_mut()
            {
                sends.push(json!(send));
            }
        }
    });
}

fn update_selection(
    meta: &mut ProviderUsageMetadata,
    update: impl FnOnce(&mut serde_json::Map<String, serde_json::Value>),
) {
    let Some(mut diagnostics) = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
    else {
        return;
    };
    let Some(attempt) = diagnostics
        .pointer_mut("/kiro_cache_routing/attempts")
        .and_then(serde_json::Value::as_array_mut)
        .and_then(|rows| rows.last_mut())
        .and_then(serde_json::Value::as_object_mut)
    else {
        return;
    };
    update(attempt);
    meta.routing_diagnostics_json = Some(diagnostics.to_string());
}
