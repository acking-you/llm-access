//! Bounded collection work submitted to the existing API maintenance workers.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Context;
use async_trait::async_trait;
use axum::{
    body::Bytes,
    http::{HeaderMap, Method},
};
use eventsource_stream::Eventsource;
use futures_util::StreamExt;
use llm_access_core::store::{is_terminal_codex_auth_error, AdminProxyStore, CodexTurnStateConfig};
use serde_json::{json, Value};

use super::{
    collection_egresses, digest_parts,
    state::{Ticket, TicketObservation, TicketSource, HEADER},
    Egress, Partition, ProbeEvent, ProbeSelection, Target, TurnStateRuntime,
};
use crate::{
    codex_refresh,
    provider::{
        codex_auth::{
            add_codex_upstream_headers, codex_upstream_base_url, compute_codex_upstream_url,
        },
        codex_capacity_routing::reserve_account_rpm,
        provider_client, CodexAuthSnapshot, ProviderDispatchDeps, ProviderState,
    },
    refresh_scheduler::{RefreshTask, RefreshTaskProvider},
};

struct Collector {
    runtime: Arc<TurnStateRuntime>,
    deps: ProviderDispatchDeps,
    proxy_store: Arc<dyn AdminProxyStore>,
}

pub(crate) fn refresh_provider(
    state: &ProviderState,
    proxy_store: Arc<dyn AdminProxyStore>,
) -> Arc<dyn RefreshTaskProvider> {
    Arc::new(Collector {
        runtime: state.codex_turn_state.clone(),
        deps: state.dispatch_deps(),
        proxy_store,
    })
}

#[async_trait]
impl RefreshTaskProvider for Collector {
    fn name(&self) -> &'static str {
        "codex_turn_state"
    }

    fn set_waker(&self, waker: Arc<tokio::sync::Notify>) {
        let _ = self.runtime.refresh_waker.set(waker);
    }

    fn urgent_tasks(&self) -> Vec<RefreshTask> {
        let state = self.runtime.inner.lock();
        if !state.config.collection_enabled {
            return vec![];
        }
        let now = chrono::Utc::now().timestamp_millis();
        state
            .partitions
            .values()
            .filter(|p| {
                (p.refill_requested || p.round.is_some())
                    && p.next_probe_ms <= now
                    && !p.probing
                    && !state
                        .rejections
                        .get(&p.target.credential)
                        .is_some_and(|r| r.1 > now)
            })
            .map(|p| RefreshTask::with_payload(self.name(), p.target.id.clone(), p.target.clone()))
            .collect()
    }

    async fn list_tasks(&self) -> anyhow::Result<Vec<RefreshTask>> {
        let mut config = self
            .deps
            .admin_config_store
            .get_admin_runtime_config()
            .await?;
        let proxies = self.proxy_store.list_admin_proxy_configs().await?;
        if config.codex_turn_state.collection_enabled
            && config.codex_turn_state.proxy_group_id.is_none()
            && config.proxy_groups.is_empty()
        {
            let available: Vec<_> = proxies
                .iter()
                .filter(|proxy| proxy.status == "active")
                .map(|proxy| proxy.id.clone())
                .collect();
            if self
                .deps
                .admin_config_store
                .bootstrap_codex_turn_state_proxy_group(&available)
                .await?
            {
                config = self
                    .deps
                    .admin_config_store
                    .get_admin_runtime_config()
                    .await?;
            }
        }
        self.runtime.configure(&config);
        self.runtime.update_proxies(proxies);
        let now = chrono::Utc::now().timestamp_millis();
        let mut state = self.runtime.inner.lock();
        state.last_inventory_ms = Some(now);
        if !config.codex_turn_state.collection_enabled {
            return Ok(vec![]);
        }
        Ok(state
            .partitions
            .values()
            .map(|p| RefreshTask::with_payload(self.name(), p.target.id.clone(), p.target.clone()))
            .collect())
    }

    async fn next_delay(&self, task: &RefreshTask) -> anyhow::Result<Duration> {
        let state = self.runtime.inner.lock();
        if let Some(p) = task
            .payload::<Target>()
            .and_then(|target| state.partitions.get(&target.id))
        {
            if p.round.is_some() || p.refill_requested {
                return Ok(Duration::from_millis(
                    p.next_probe_ms
                        .saturating_sub(chrono::Utc::now().timestamp_millis())
                        .max(1) as u64,
                ));
            }
        }
        Ok(Duration::from_secs(state.config.check_interval_seconds))
    }

    async fn refresh_task(&self, task: &RefreshTask) -> anyhow::Result<()> {
        let config = self
            .deps
            .admin_config_store
            .get_admin_runtime_config()
            .await?;
        self.runtime.configure(&config);
        if !config.codex_turn_state.collection_enabled {
            return Ok(());
        }
        let now = chrono::Utc::now().timestamp_millis();
        {
            let mut state = self.runtime.inner.lock();
            let target = task
                .payload::<Target>()
                .context("missing turn-state target")?;
            let Some(mut p) = state.partitions.get_mut(&target.id) else {
                return Ok(());
            };
            if p.target.generation != target.generation
                || !p.sample_due(&config.codex_turn_state, now)
            {
                return Ok(());
            }
        }
        self.runtime
            .update_proxies(self.proxy_store.list_admin_proxy_configs().await?);
        let task_target = task
            .payload::<Target>()
            .context("missing turn-state target")?;
        let Some(target) = self
            .runtime
            .inner
            .lock()
            .partitions
            .get(&task_target.id)
            .map(|p| p.target.clone())
        else {
            return Ok(());
        };
        let target = &target;
        let now = chrono::Utc::now().timestamp_millis();
        let (epoch, mut egresses, mut weights, round) = {
            let mut state = self.runtime.inner.lock();
            if state
                .rejections
                .get(&target.credential)
                .is_some_and(|value| value.1 > now)
            {
                return Ok(());
            }
            let egresses = collection_egresses(&state, &target.account_egress);
            let group = state
                .groups
                .iter()
                .find(|g| Some(&g.id) == state.config.proxy_group_id.as_ref());
            let weights: Vec<_> = egresses
                .iter()
                .map(|egress| {
                    group
                        .zip(egress.id.as_deref())
                        .map_or(1, |(group, id)| group.weight(id))
                })
                .collect();
            let epoch = state.epoch;
            let Some(mut p) = state.partitions.get_mut(&target.id) else {
                return Ok(());
            };
            if p.target.generation != target.generation
                || !p.sample_due(&config.codex_turn_state, now)
            {
                return Ok(());
            }
            let round = p.begin_sample(&config.codex_turn_state, now);
            self.runtime.dirty.notify_one();
            (epoch, egresses, weights, round)
        };
        // Synchronous Drop also covers cancellation, timeout, and early storage
        // failures.
        let mut round_guard = RoundGuard {
            runtime: self.runtime.clone(),
            id: target.id.clone(),
            credential: target.credential.clone(),
            generation: target.generation,
            cooldown: config.codex_turn_state.probe_cooldown_seconds,
            interval: config.codex_turn_state.probe_interval_seconds,
            jitter: config.codex_turn_state.probe_jitter_seconds,
            continue_round: false,
        };
        if egresses.is_empty() {
            self.finish_event(
                target,
                None,
                epoch,
                ProbeOutcome::failure("proxy_group_unavailable"),
                0,
            )
            .await?;
            return Ok(());
        }
        let Some(route) = self
            .deps
            .route_store
            .resolve_codex_account_route(&target.account_name)
            .await?
        else {
            let mut state = self.runtime.inner.lock();
            if state
                .partitions
                .get(&target.id)
                .is_some_and(|p| p.target.generation == target.generation)
            {
                state.partitions.remove(&target.id);
            }
            return Ok(());
        };
        let blocked = if route
            .cached_error_message
            .as_deref()
            .is_some_and(is_terminal_codex_auth_error)
        {
            Some("account_auth_rejected")
        } else if self
            .deps
            .codex_account_cooldowns
            .cooldown_for_account(&route.account_name)
            .is_some()
        {
            Some("account_cooldown")
        } else if self
            .deps
            .codex_account_cooldowns
            .cooldown_for_model_overload(&route.account_name, &target.model)
            .is_some()
        {
            Some("model_cooldown")
        } else {
            None
        };
        if let Some(reason) = blocked {
            self.finish_event(target, None, epoch, ProbeOutcome::failure(reason), 0)
                .await?;
            return Ok(());
        }
        let ctx = match codex_refresh::ensure_context_for_route(
            &route,
            self.deps.route_store.as_ref(),
            false,
        )
        .await
        {
            Ok(ctx) => ctx,
            Err(error) => {
                self.finish_event(
                    target,
                    None,
                    epoch,
                    ProbeOutcome::failure("auth_refresh_failed"),
                    0,
                )
                .await?;
                return Err(error);
            },
        };
        let auth = CodexAuthSnapshot {
            access_token: ctx.access_token,
            account_id: ctx.account_id,
            installation_id: route.installation_id.clone(),
            is_fedramp_account: ctx.is_fedramp_account,
        };
        let credential = digest_parts(&[
            &auth.access_token,
            auth.account_id.as_deref().unwrap_or_default(),
            &route.rpm_identity,
            &codex_upstream_base_url(),
            target.routing_override.as_deref().unwrap_or_default(),
        ]);
        if credential != target.credential {
            let _changed = super::persistence::DirtyOnDrop(&self.runtime.dirty);
            let mut state = self.runtime.inner.lock();
            if state.partitions.get(&target.id).is_some_and(|p| {
                p.target.generation == target.generation && p.target.credential == target.credential
            }) {
                let id = digest_parts(&[
                    &route.account_name,
                    auth.account_id.as_deref().unwrap_or_default(),
                    &codex_upstream_base_url(),
                    target.routing_override.as_deref().unwrap_or_default(),
                ]);
                if id != target.id {
                    state.partitions.remove(&target.id);
                } else {
                    state.next_generation = state.next_generation.wrapping_add(1);
                    let generation = state.next_generation;
                    if let Some(mut p) = state.partitions.get_mut(&target.id) {
                        p.target.credential = credential;
                        p.target.generation = generation;
                        p.probing = false;
                        p.round = None;
                        p.next_probe_ms = p.next_sample_not_before_ms;
                    }
                }
            }
            return Ok(());
        }
        // Re-resolve the account's ordinary egress and envelope rule after auth
        // refresh. A queued account target must not pin a superseded account
        // proxy binding.
        if config.codex_turn_state.proxy_group_id.is_none() {
            weights = vec![1];
            egresses = vec![Egress {
                id: None,
                name: None,
                proxy: route.proxy.clone(),
            }];
        }
        if let Some(mut p) = self
            .runtime
            .inner
            .lock()
            .partitions
            .get_mut(&target.id)
            .filter(|p| {
                p.target.generation == target.generation && p.target.credential == target.credential
            })
        {
            p.target.blocks = super::expected_blocks(&config.codex_turn_state, &auth);
            p.target.account_egress.proxy = route.proxy.clone();
        }
        let latest = self
            .deps
            .admin_config_store
            .get_admin_runtime_config()
            .await?;
        if latest.codex_turn_state != config.codex_turn_state
            || latest.proxy_groups != config.proxy_groups
        {
            self.runtime.configure(&latest);
            return Ok(());
        }
        {
            let state = self.runtime.inner.lock();
            if state.epoch != epoch
                || !state.partitions.get(&target.id).is_some_and(|p| {
                    p.target.generation == target.generation
                        && p.target.credential == target.credential
                        && p.round.as_ref().is_some_and(|r| r.id == round.id)
                })
            {
                return Ok(());
            }
        }
        let total_weight = weights.iter().map(|&weight| u64::from(weight)).sum::<u64>();
        // Independent weighted draws with replacement preserve the configured
        // probabilities on every attempt, even when the round ends early.
        let draw = rand::random_range(0..total_weight);
        let selected = weighted_index(&weights, draw);
        let egress = &egresses[selected];
        let selection = ProbeSelection {
            round_id: round.id.clone(),
            attempt: round.attempt,
            proxy_group_id: config.codex_turn_state.proxy_group_id.clone(),
            weight: weights[selected],
            total_weight,
            draw,
        };
        let Ok(_permit) = self.deps.request_limiter.try_acquire(
            format!("account:codex:{}", route.account_name),
            route.account_request_max_concurrency,
            route.account_request_min_start_interval_ms,
        ) else {
            self.finish_event(
                target,
                Some(egress),
                epoch,
                ProbeOutcome::failure("account_busy").with_selection(selection),
                0,
            )
            .await?;
            return Ok(());
        };
        let Ok(reservation) = reserve_account_rpm(
            &self.deps.rpm_limiter,
            &format!("codex:{}", route.rpm_identity),
            route.account_request_rpm_limit,
            false,
            Instant::now(),
        ) else {
            self.finish_event(
                target,
                Some(egress),
                epoch,
                ProbeOutcome::failure("local_account_rpm").with_selection(selection),
                0,
            )
            .await?;
            return Ok(());
        };
        if self.deps.global_request_limiter.admit().await.is_err() {
            self.finish_event(
                target,
                Some(egress),
                epoch,
                ProbeOutcome::failure("global_request_limit").with_selection(selection),
                0,
            )
            .await?;
            return Ok(());
        }
        let started = Instant::now();
        let timeout = Duration::from_secs(config.codex_turn_state.probe_timeout_seconds);
        let outcome = tokio::time::timeout(
            timeout,
            probe(target, &auth, egress, &config.codex_client_version, reservation),
        )
        .await
        .unwrap_or_else(|_| ProbeOutcome {
            attempted: true,
            ..ProbeOutcome::failure("probe_timeout")
        });
        let rejection = outcome.rejected_status;
        let stop = outcome.stop_round;
        self.finish_event(
            target,
            Some(egress),
            epoch,
            outcome.with_selection(selection),
            started.elapsed().as_millis() as u64,
        )
        .await?;
        if let Some(status) = rejection {
            let cooldown = Duration::from_secs(config.codex_turn_state.probe_cooldown_seconds);
            if self
                .runtime
                .inner
                .lock()
                .partitions
                .get(&target.id)
                .is_some_and(|p| {
                    p.target.generation == target.generation
                        && p.target.credential == target.credential
                })
            {
                self.deps
                    .codex_account_cooldowns
                    .mark_account_cooldown(&route.account_name, cooldown);
            }
            tracing::info!(account = %route.account_name, status, "turn-state collector paused after upstream rejection");
            return Ok(());
        }
        if stop {
            return Ok(());
        }
        round_guard.continue_round = true;

        Ok(())
    }
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct SamplingRound {
    pub id: String,
    pub trigger: String,
    pub attempt: u32,
    pub limit: u32,
    pub started_at_ms: i64,
}

impl Partition {
    fn sample_due(&mut self, config: &CodexTurnStateConfig, now: i64) -> bool {
        !self.probing
            && self.next_probe_ms <= now
            && (self.round.is_some()
                || self.refill_requested
                || self.slots.needs_collection(self.target.blocks, config, now))
    }

    fn begin_sample(&mut self, config: &CodexTurnStateConfig, now: i64) -> SamplingRound {
        let round = self.round.get_or_insert_with(|| SamplingRound {
            id: uuid::Uuid::new_v4().to_string(),
            trigger: if self.refill_requested { "unhealthy_ticket" } else { "periodic" }.into(),
            attempt: 0,
            limit: if self.refill_requested { 1 } else { config.max_probes_per_round },
            started_at_ms: now,
        });
        round.attempt += 1;
        self.probing = true;
        self.refill_requested = false;
        // Persist a conservative deadline while the sample is in flight; a
        // restart must not replay it immediately or turn spacing into a burst.
        self.next_probe_ms = now
            + (config.probe_timeout_seconds
                + config.probe_interval_seconds
                + config.probe_jitter_seconds) as i64
                * 1000;
        round.clone()
    }

    pub(super) fn request_refill(&mut self, now: i64) -> bool {
        // Pending and active work owns its deadline and budget. Business
        // feedback must not postpone it, extend it, or stack another round.
        if self.refill_requested || self.probing || self.round.is_some() {
            return false;
        }
        self.refill_requested = true;
        self.next_probe_ms = now.max(self.next_sample_not_before_ms);
        true
    }
}

struct RoundGuard {
    runtime: Arc<TurnStateRuntime>,
    id: String,
    credential: String,
    generation: u64,
    cooldown: u64,
    interval: u64,
    jitter: u64,
    continue_round: bool,
}
impl Drop for RoundGuard {
    fn drop(&mut self) {
        let _changed = super::persistence::DirtyOnDrop(&self.runtime.dirty);
        if let Some(mut p) = self
            .runtime
            .inner
            .lock()
            .partitions
            .get_mut(&self.id)
            .filter(|p| {
                p.target.generation == self.generation && p.target.credential == self.credential
            })
        {
            let now = chrono::Utc::now().timestamp_millis();
            p.probing = false;
            p.next_sample_not_before_ms =
                now + (self.interval + rand::random_range(0..=self.jitter)) as i64 * 1000;
            if !self.continue_round || p.round.as_ref().is_some_and(|r| r.attempt >= r.limit) {
                p.round = None;
            }
            p.next_probe_ms = if p.round.is_some() || p.refill_requested {
                p.next_sample_not_before_ms
            } else {
                p.next_sample_not_before_ms
                    .max(now + self.cooldown as i64 * 1000)
            };
        }
        self.runtime.wake_collector();
    }
}

struct ProbeOutcome {
    selection: Option<ProbeSelection>,
    attempted: bool,
    usage_reported: bool,
    ticket: Option<Ticket>,
    headers: HeaderMap,
    headers_received_at_ms: i64,
    status: Option<u16>,
    rejected_status: Option<u16>,
    retry_after_seconds: u64,
    reason: &'static str,
    stop_round: bool,
    input_tokens: u64,
    input_cached_tokens: u64,
    output_tokens: u64,
}
impl ProbeOutcome {
    fn failure(reason: &'static str) -> Self {
        Self {
            selection: None,
            attempted: false,
            usage_reported: false,
            ticket: None,
            headers: HeaderMap::new(),
            headers_received_at_ms: 0,
            status: None,
            rejected_status: None,
            retry_after_seconds: 0,
            reason,
            stop_round: false,
            input_tokens: 0,
            input_cached_tokens: 0,
            output_tokens: 0,
        }
    }

    fn with_selection(mut self, selection: ProbeSelection) -> Self {
        self.selection = Some(selection);
        self
    }
}

fn weighted_index(weights: &[u32], mut draw: u64) -> usize {
    for (index, &weight) in weights.iter().enumerate() {
        if draw < u64::from(weight) {
            return index;
        }
        draw -= u64::from(weight);
    }
    unreachable!("draw is below the positive sum of available weights")
}

impl Collector {
    async fn finish_event(
        &self,
        target: &Target,
        egress: Option<&Egress>,
        epoch: u64,
        outcome: ProbeOutcome,
        duration_ms: u64,
    ) -> anyhow::Result<bool> {
        let (accepted, event) =
            self.finish_event_in_memory(target, egress, epoch, outcome, duration_ms);
        self.deps
            .control_store
            .apply_usage_rollup_owned(event.into_usage())
            .await
            .context("persist turn-state collection usage event")?;
        Ok(accepted)
    }

    fn finish_event_in_memory(
        &self,
        target: &Target,
        egress: Option<&Egress>,
        epoch: u64,
        outcome: ProbeOutcome,
        duration_ms: u64,
    ) -> (bool, ProbeEvent) {
        let _changed = super::persistence::DirtyOnDrop(&self.runtime.dirty);
        let now = chrono::Utc::now().timestamp_millis();
        let mut state = self.runtime.inner.lock();
        let config = state.config.clone();
        let rejection_deadline = state
            .partitions
            .values()
            .filter(|p| p.target.credential == target.credential)
            .map(|p| p.last_used + Duration::from_secs(config.idle_lifetime_seconds))
            .max();
        // Rejections survive configuration changes; publishing tickets does not.
        if let (Some(status), Some(rejection_deadline)) = (
            outcome.rejected_status.filter(|_| {
                state
                    .partitions
                    .values()
                    .any(|p| p.target.credential == target.credential)
            }),
            rejection_deadline,
        ) {
            let until = if status == 429 {
                now + outcome
                    .retry_after_seconds
                    .max(config.probe_cooldown_seconds)
                    .min(604800) as i64
                    * 1000
            } else {
                i64::MAX
            };
            state
                .rejections
                .insert(target.credential.clone(), (status, until), rejection_deadline);
        }
        // Keep metadata for returned tickets even when the response failed or
        // was incomplete. Only the completed-response candidate may enter slots.
        let returned = outcome.ticket.clone().or_else(|| {
            outcome
                .headers
                .get(HEADER)
                .and_then(|header| header.to_str().ok())
                .and_then(|value| Ticket::parse(value).ok())
        });
        let blocks = returned.as_ref().map(|t| t.blocks);
        let expected_blocks = state
            .partitions
            .get(&target.id)
            .filter(|p| {
                p.target.generation == target.generation && p.target.credential == target.credential
            })
            .map_or(target.blocks, |p| p.target.blocks);
        let ticket_observation = outcome
            .headers
            .get(HEADER)
            .and_then(|header| header.to_str().ok())
            .or_else(|| returned.as_ref().map(|ticket| ticket.value.as_str()))
            .map(|value| TicketObservation::new(value, expected_blocks));
        let fingerprint = returned.as_ref().map(|t| t.fingerprint.clone());
        let issued_at_ms = returned.as_ref().map(|t| t.issued_at_ms);
        let mut replaced_fingerprint = None;
        let mut pool_size = 0;
        let mut accepted = false;
        let mut reason = outcome.reason;
        if state.epoch == epoch && state.config.collection_enabled {
            if let Some(mut p) = state.partitions.get_mut(&target.id).filter(|p| {
                p.target.generation == target.generation && p.target.credential == target.credential
            }) {
                let blocks = p.target.blocks;
                p.slots
                    .observe_time(&outcome.headers, outcome.headers_received_at_ms);
                p.slots.maintain(blocks, &config, now);
                if let (Some(ticket), Some(egress)) = (outcome.ticket, egress) {
                    let admission = p.slots.offer(
                        ticket,
                        egress.clone(),
                        blocks,
                        &config,
                        now,
                        TicketSource::Background,
                    );
                    accepted = admission.accepted();
                    reason = admission.outcome;
                    replaced_fingerprint = admission.replaced_fingerprint;
                    if accepted {
                        reason = "accepted";
                        p.accepted += 1;
                    }
                }
                p.probes += u64::from(outcome.attempted);
                p.last_probe_ms = Some(now);
                p.last_result = reason;
                pool_size = p.slots.len();
            } else {
                reason = "account_changed";
            }
        } else {
            reason = "configuration_changed";
        }
        state.totals.probes += u64::from(outcome.attempted);
        state.totals.accepted += u64::from(accepted);
        state.totals.input_tokens += outcome.input_tokens;
        state.totals.output_tokens += outcome.output_tokens;
        state.totals.usage_missing_events +=
            u64::from(outcome.attempted && !outcome.usage_reported);
        tracing::info!(account = %target.account_name, model = %target.model,
            proxy_id = egress.and_then(|e| e.id.as_deref()), result = reason, status = outcome.status,
            blocks, duration_ms, input_tokens = outcome.input_tokens, output_tokens = outcome.output_tokens,
            attempted = outcome.attempted, usage_missing = outcome.attempted && !outcome.usage_reported,
            "codex turn-state collection");
        let event = ProbeEvent {
            ticket: ticket_observation,
            proxy: egress.map(|egress| egress.diagnostic(&state.proxies)),
            event_id: format!("llm-usage-{}", uuid::Uuid::new_v4()),
            selection: outcome.selection,
            issued_at_ms,
            expires_at_ms: issued_at_ms.map(|at| at + config.state_ttl_seconds as i64 * 1000),
            source: TicketSource::Background,
            request_kind: "background_probe".into(),
            is_compact: false,
            fingerprint,
            replaced_fingerprint,
            refresh_trigger_fingerprint: None,
            refill_requested: false,
            pool_size,
            attempted: outcome.attempted,
            usage_missing: outcome.attempted && !outcome.usage_reported,
            at_ms: now,
            account_name: target.account_name.clone(),
            model: target.model.clone(),
            proxy_config_id: egress.and_then(|e| e.id.clone()),
            proxy_name: egress.and_then(|e| e.name.clone()),
            result: reason,
            http_status: outcome.status,
            blocks,
            duration_ms,
            input_tokens: outcome.input_tokens,
            input_cached_tokens: outcome.input_cached_tokens,
            output_tokens: outcome.output_tokens,
        };
        state.events.push_front(event.clone());
        state.events.truncate(200);
        (accepted, event)
    }
}

impl ProbeEvent {
    fn into_usage(self) -> llm_access_core::usage::UsageEvent {
        use llm_access_core::{
            provider::{ProtocolFamily, ProviderType},
            usage::{UsageEvent, UsageTiming},
        };
        let diagnostic = json!({
            "special_request_type": "codex_turn_state_probe", "billing_scope": "background_collection",
            "codex_turn_state_probe": self,
        });
        UsageEvent {
            event_id: self.event_id,
            created_at_ms: self.at_ms,
            provider_type: ProviderType::Codex,
            protocol_family: ProtocolFamily::OpenAi,
            // Account-scoped maintenance has no API-key owner. It must never
            // consume the triggering user's quota or create a synthetic key.
            key_id: String::new(),
            key_name: "Turn State 后台采集".into(),
            account_name: Some(self.account_name),
            request_method: "POST".into(),
            request_url: "internal://codex/turn-state/probe".into(),
            endpoint: "/internal/codex/turn-state/probe".into(),
            model: Some(self.model.clone()),
            mapped_model: Some(self.model),
            status_code: self
                .http_status
                .map(i64::from)
                .unwrap_or(if self.attempted { 502 } else { 0 }),
            input_uncached_tokens: self
                .input_tokens
                .saturating_sub(self.input_cached_tokens)
                .min(i64::MAX as u64) as i64,
            input_cached_tokens: self.input_cached_tokens.min(i64::MAX as u64) as i64,
            output_tokens: self.output_tokens.min(i64::MAX as u64) as i64,
            usage_missing: self.usage_missing,
            routing_diagnostics_json: Some(diagnostic.to_string()),
            timing: UsageTiming {
                latency_ms: Some(self.duration_ms.min(i64::MAX as u64) as i64),
                ..Default::default()
            },
            ..Default::default()
        }
    }
}

async fn probe(
    target: &Target,
    auth: &CodexAuthSnapshot,
    egress: &Egress,
    client_version: &str,
    reservation: Option<crate::provider::RpmReservation>,
) -> ProbeOutcome {
    let mut outcome = ProbeOutcome::failure("transport_error");
    let Ok(client) = provider_client(egress.proxy.as_ref()) else {
        return outcome;
    };
    let mut headers = HeaderMap::new();
    if let Some(routing) = &target.routing_override {
        if let Ok(value) = routing.parse() {
            headers.insert("x-openai-account-routing-override", value);
        }
    }
    let body = json!({"model": target.model, "instructions": "Reply with OK.",
        "input": [{"type":"message", "role":"user", "content":[{"type":"input_text", "text":"Reply with OK."}]}],
        "stream":true, "store":false, "parallel_tool_calls":true, "include":["reasoning.encrypted_content"]});
    let prepared = llm_access_codex::request::prepare_gateway_request_from_bytes_for_client_version(
        "/v1/responses",
        "",
        Method::POST,
        &headers,
        Bytes::from(body.to_string()),
        1 << 20,
        client_version,
    );
    let Ok(prepared) = prepared else {
        outcome.reason = "probe_preparation_failed";
        return outcome;
    };
    let Ok(wire) = llm_access_codex::request::prepare_codex_http_request_body(&prepared) else {
        outcome.reason = "probe_preparation_failed";
        return outcome;
    };
    let url = compute_codex_upstream_url(&codex_upstream_base_url(), &prepared.upstream_path);
    let request = add_codex_upstream_headers(
        client.post(url),
        &headers,
        &prepared,
        &wire,
        auth,
        client_version,
    );
    let Ok(request) = request.build() else {
        return outcome;
    };
    if let Some(reservation) = reservation {
        reservation.commit();
    }
    outcome.attempted = true;
    let Ok(response) = client.execute(request).await else {
        return outcome;
    };
    outcome.headers_received_at_ms = chrono::Utc::now().timestamp_millis();
    outcome.status = Some(response.status().as_u16());
    outcome.headers = response.headers().clone();
    outcome.retry_after_seconds =
        super::super::errors::retry_after_header_duration(response.headers())
            .map(|duration| duration.as_secs())
            .unwrap_or_default();
    if response.status().as_u16() != 200 {
        outcome.reason = "upstream_http_error";
        outcome.rejected_status = outcome.status.filter(|s| matches!(s, 401 | 403 | 429));
        outcome.stop_round = outcome.rejected_status.is_some();
        return outcome;
    }
    let mut total = 0usize;
    let bounded = response.bytes_stream().map(move |chunk| {
        let chunk = chunk.map_err(|_| "transport_error")?;
        total = total.saturating_add(chunk.len());
        if total > 1 << 20 {
            return Err("probe_response_too_large");
        }
        Ok(chunk)
    });
    let mut events = bounded.eventsource();
    let mut completed = false;
    let mut failed = false;
    outcome.reason = "incomplete_response";
    while let Some(event) = events.next().await {
        let Ok(event) = event else {
            return outcome;
        };
        let Ok(value) = serde_json::from_str::<Value>(&event.data) else {
            continue;
        };
        let kind = value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or(&event.event);
        if let Some(usage) =
            llm_access_codex::response::extract_usage_from_bytes(event.data.as_bytes())
        {
            outcome.usage_reported = true;
            outcome.input_tokens = usage.input_uncached_tokens + usage.input_cached_tokens;
            outcome.input_cached_tokens = usage.input_cached_tokens;
            outcome.output_tokens = usage.output_tokens;
        }
        match kind {
            "response.completed" => completed = true,
            "response.failed" | "response.incomplete" | "error" => {
                failed = true;
                outcome.stop_round = true;
                let code = value
                    .pointer("/response/error/code")
                    .or_else(|| value.pointer("/error/code"))
                    .or_else(|| value.get("code"))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if matches!(code, "rate_limit_exceeded" | "insufficient_quota") {
                    outcome.rejected_status = Some(429);
                    outcome.reason = "upstream_rate_limited";
                } else if matches!(code, "server_is_overloaded" | "slow_down") {
                    if outcome.rejected_status.is_none() {
                        outcome.reason = "model_capacity";
                    }
                } else if outcome.rejected_status.is_none() {
                    outcome.reason = "response_failed";
                }
            },
            _ => {},
        }
    }
    if failed || !completed {
        return outcome;
    }
    let Some(value) = outcome.headers.get(HEADER).and_then(|v| v.to_str().ok()) else {
        outcome.reason = "missing_state_header";
        return outcome;
    };
    match Ticket::parse(value) {
        Ok(ticket) => {
            outcome.ticket = Some(ticket);
            outcome.reason = "candidate";
        },
        Err(reason) => outcome.reason = reason,
    }
    outcome
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::{response::IntoResponse, Router};
    use base64::Engine as _;

    use super::*;

    #[tokio::test]
    async fn account_rounds_are_independent_spaced_and_coalesce_business_triggers() {
        use super::super::tests::{auth, key, request};
        let runtime = Arc::new(TurnStateRuntime::default());
        let mut config = llm_access_core::store::AdminRuntimeConfig::default();
        config.codex_turn_state.collection_enabled = true;
        let mut ids = Vec::new();
        for account in ["a", "b"] {
            let route = crate::provider::tests::codex_route_for_account(account, account);
            ids.push(
                runtime
                    .select(
                        &key("k"),
                        &route,
                        &auth(account),
                        &request("gpt-6-astra"),
                        &HeaderMap::new(),
                        &config,
                    )
                    .expect("select")
                    .partition
                    .expect("partition"),
            );
        }
        let now = chrono::Utc::now().timestamp_millis();
        let (target, first) = {
            let mut state = runtime.inner.lock();
            let mut a = state.partitions.get_mut(&ids[0]).expect("a");
            let first = a.begin_sample(&config.codex_turn_state, now);
            assert_eq!(first.trigger, "periodic");
            a.request_refill(now);
            assert!(!a.refill_requested, "coalesce without stacking another round");
            assert!(!a.sample_due(&config.codex_turn_state, now));
            let target = a.target.clone();
            drop(a);
            let mut b = state.partitions.get_mut(&ids[1]).expect("b");
            assert!(b.sample_due(&config.codex_turn_state, now), "a cannot block b");
            let b_round = b.begin_sample(&config.codex_turn_state, now);
            assert_eq!(b_round.trigger, "periodic");
            assert_ne!(b_round.id, first.id);
            (target, first)
        };
        let guard = RoundGuard {
            runtime: runtime.clone(),
            id: ids[0].clone(),
            credential: target.credential.clone(),
            generation: target.generation,
            cooldown: 180,
            interval: 120,
            jitter: 30,
            continue_round: true,
        };
        drop(guard);
        let mut state = runtime.inner.lock();
        let mut a = state.partitions.get_mut(&ids[0]).expect("a");
        assert!((120_000..=151_000).contains(&(a.next_probe_ms - now)));
        let due = a.next_probe_ms;
        a.request_refill(now + 10_000);
        assert_eq!(a.next_probe_ms, due, "online failures cannot bypass spacing");
        assert!(!a.sample_due(&config.codex_turn_state, due - 1));
        assert!(a.sample_due(&config.codex_turn_state, due));
        let second = a.begin_sample(&config.codex_turn_state, due);
        assert_eq!(second.id, first.id);
        assert_eq!(second.attempt, 2);
        assert_eq!(second.limit, 5);
    }

    #[tokio::test]
    async fn business_refill_is_one_sample_and_pending_or_active_work_is_unchanged() {
        use super::super::tests::{auth, key, request};
        let runtime = Arc::new(TurnStateRuntime::default());
        let mut config = llm_access_core::store::AdminRuntimeConfig::default();
        config.codex_turn_state.collection_enabled = true;
        let route = crate::provider::tests::codex_route_for_account("a", "token");
        let id = runtime
            .select(
                &key("k"),
                &route,
                &auth("token"),
                &request("gpt-6-astra"),
                &HeaderMap::new(),
                &config,
            )
            .expect("select")
            .partition
            .expect("partition");
        let now = chrono::Utc::now().timestamp_millis();
        let target = {
            let mut state = runtime.inner.lock();
            let mut p = state.partitions.get_mut(&id).expect("partition");
            p.next_sample_not_before_ms = now + 120_000;
            assert!(p.request_refill(now));
            let due = p.next_probe_ms;
            assert!(!p.request_refill(due + 10));
            assert_eq!(p.next_probe_ms, due, "pending work must not be postponed");
            let round = p.begin_sample(&config.codex_turn_state, due);
            assert_eq!(round.trigger, "unhealthy_ticket");
            assert_eq!(round.attempt, 1);
            assert_eq!(round.limit, 1, "business feedback ignores the periodic budget");
            let in_flight_deadline = p.next_probe_ms;
            assert!(!p.request_refill(due + 20));
            assert_eq!(p.next_probe_ms, in_flight_deadline);
            assert!(!p.refill_requested);
            p.target.clone()
        };
        drop(RoundGuard {
            runtime: runtime.clone(),
            id: id.clone(),
            credential: target.credential,
            generation: target.generation,
            cooldown: 180,
            interval: 120,
            jitter: 30,
            continue_round: true,
        });
        let mut state = runtime.inner.lock();
        let mut p = state.partitions.get_mut(&id).expect("partition");
        assert!(p.round.is_none());
        assert!(!p.probing);
        assert!(!p.refill_requested);
        assert!(p.request_refill(now + 10), "a later business failure can schedule one new sample");
        assert!(p.next_probe_ms >= p.next_sample_not_before_ms);
    }

    #[tokio::test]
    async fn collection_round_stops_at_its_budget_and_cancellation_releases_only_its_account() {
        use super::super::tests::{auth, key, request};
        let runtime = Arc::new(TurnStateRuntime::default());
        let mut config = llm_access_core::store::AdminRuntimeConfig::default();
        config.codex_turn_state.collection_enabled = true;
        let route = crate::provider::tests::codex_route_for_account("a", "token");
        let id = runtime
            .select(
                &key("k"),
                &route,
                &auth("token"),
                &request("gpt-6-astra"),
                &HeaderMap::new(),
                &config,
            )
            .expect("select")
            .partition
            .expect("partition");
        for attempt in 1..=5 {
            let target = {
                let mut state = runtime.inner.lock();
                let mut p = state.partitions.get_mut(&id).expect("partition");
                let due = p.next_probe_ms;
                assert!(p.sample_due(&config.codex_turn_state, due));
                assert_eq!(p.begin_sample(&config.codex_turn_state, due).attempt, attempt);
                p.target.clone()
            };
            drop(RoundGuard {
                runtime: runtime.clone(),
                id: id.clone(),
                credential: target.credential,
                generation: target.generation,
                cooldown: 180,
                interval: 120,
                jitter: 0,
                continue_round: true,
            });
        }
        {
            let state = runtime.inner.lock();
            let p = state.partitions.get(&id).expect("partition");
            assert!(p.round.is_none());
            assert!(!p.probing);
        }
        let target = {
            let mut state = runtime.inner.lock();
            let mut p = state.partitions.get_mut(&id).expect("partition");
            let due = p.next_probe_ms;
            p.begin_sample(&config.codex_turn_state, due);
            p.target.clone()
        };
        drop(RoundGuard {
            runtime: runtime.clone(),
            id: id.clone(),
            credential: target.credential,
            generation: target.generation,
            cooldown: 180,
            interval: 120,
            jitter: 0,
            continue_round: false,
        });
        let state = runtime.inner.lock();
        let p = state.partitions.get(&id).expect("partition");
        assert!(!p.probing);
        assert!(p.round.is_none(), "cancelled or rejected probes stop the round");
    }

    #[test]
    fn weighted_draws_match_exact_probabilities_and_skip_zero_weights() {
        let weights = [0, 1, 3, 0, 6];
        let mut counts = [0; 5];
        for draw in 0..10 {
            counts[weighted_index(&weights, draw)] += 1;
        }
        assert_eq!(counts, weights);
    }

    #[tokio::test]
    async fn admin_collection_history_persists_weight_and_rejected_ticket_observation() {
        use super::super::tests::{auth, key, request, ticket};
        let runtime = Arc::new(TurnStateRuntime::default());
        let mut config = llm_access_core::store::AdminRuntimeConfig::default();
        config.codex_turn_state.collection_enabled = true;
        let route = crate::provider::tests::codex_route_for_account("a", "token");
        let selected = runtime
            .select(
                &key("key"),
                &route,
                &auth("token"),
                &request("gpt-6-astra"),
                &HeaderMap::new(),
                &config,
            )
            .expect("selection");
        let target = runtime
            .inner
            .lock()
            .partitions
            .get(selected.partition.as_ref().expect("partition"))
            .expect("pool")
            .target
            .clone();
        let store = Arc::new(crate::provider::tests::RecordingControlStore::default());
        let provider = ProviderState::new(
            store.clone(),
            Arc::new(llm_access_core::store::EmptyProviderRouteStore),
        );
        let collector = Collector {
            runtime: runtime.clone(),
            deps: provider.dispatch_deps(),
            proxy_store: Arc::new(llm_access_core::store::EmptyAdminProxyStore),
        };
        let now = chrono::Utc::now().timestamp_millis();
        let cases = [
            ("incomplete_response", ticket(now, 10, 9).value, false, true),
            ("invalid_state_envelope", "not-a-ticket".into(), false, false),
            ("shape_mismatch", ticket(now, 11, 9).value, true, false),
            ("state_time_rejected", ticket(now - 3_700_000, 10, 9).value, true, true),
        ];
        let epoch = runtime.inner.lock().epoch;
        for (index, (reason, value, completed, length_matches)) in cases.into_iter().enumerate() {
            let mut outcome = ProbeOutcome::failure(reason);
            outcome
                .headers
                .insert(HEADER, value.parse().expect("header"));
            if completed {
                outcome.ticket = Some(Ticket::parse(&value).expect("valid envelope"));
            }
            outcome.attempted = true;
            outcome.status = Some(200);
            outcome.input_tokens = 15;
            outcome.input_cached_tokens = 10;
            outcome.usage_reported = true;
            let accepted = collector
                .finish_event(
                    &target,
                    Some(&target.account_egress),
                    epoch,
                    outcome.with_selection(ProbeSelection {
                        round_id: "round-a".into(),
                        attempt: index as u32 + 1,
                        proxy_group_id: Some("group-a".into()),
                        weight: 3,
                        total_weight: 10,
                        draw: 2,
                    }),
                    100,
                )
                .await
                .expect("durable history");
            assert!(!accepted);
            assert_eq!(
                runtime
                    .inner
                    .lock()
                    .partitions
                    .get(&target.id)
                    .expect("pool")
                    .slots
                    .len(),
                0
            );
            let events = store.usage_events.lock().expect("events");
            assert_eq!(events.len(), index + 1);
            let event = events.last().expect("persisted event");
            assert!(event.key_id.is_empty());
            assert_eq!(event.billable_tokens, 0);
            assert_eq!((event.input_uncached_tokens, event.input_cached_tokens), (5, 10));
            let diag: Value = serde_json::from_str(
                event
                    .routing_diagnostics_json
                    .as_deref()
                    .expect("diagnostics"),
            )
            .expect("JSON");
            let probe = &diag["codex_turn_state_probe"];
            assert_eq!(probe["ticket"]["value"], value);
            assert_eq!(probe["ticket"]["expected_length"], 292);
            assert_eq!(probe["ticket"]["length_matches"], length_matches);
            assert_eq!(probe["result"], reason);
            assert_eq!(probe["pool_size"], 0);
            assert_eq!(probe["selection"]["weight"], 3);
            assert_eq!(probe["selection"]["attempt"], index + 1);
            let batch = llm_access_core::store::UsageRollupBatch::from_usage_events(
                "history".into(),
                None,
                1,
                &events,
            )
            .expect("rollup");
            assert!(batch.deltas.is_empty());
            assert!(!batch.account_model_deltas.is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn gc_during_probe_records_result_but_never_updates_recreated_pool() {
        use super::super::tests::{auth, key, request, ticket};
        let runtime = Arc::new(TurnStateRuntime::default());
        let mut config = llm_access_core::store::AdminRuntimeConfig::default();
        config.codex_turn_state.collection_enabled = true;
        let route = crate::provider::tests::codex_route_for_account("a", "token");
        let select = || {
            runtime
                .select(
                    &key("key"),
                    &route,
                    &auth("token"),
                    &request("gpt-6-astra"),
                    &HeaderMap::new(),
                    &config,
                )
                .expect("selection")
        };
        let selected = select();
        let id = selected.partition.expect("id");
        let target = runtime
            .inner
            .lock()
            .partitions
            .get(&id)
            .expect("pool")
            .target
            .clone();
        let epoch = runtime.inner.lock().epoch;
        runtime
            .inner
            .lock()
            .partitions
            .get_mut(&id)
            .expect("pool")
            .probing = true;
        let round = RoundGuard {
            runtime: runtime.clone(),
            id: id.clone(),
            credential: target.credential.clone(),
            generation: target.generation,
            cooldown: 180,
            interval: 120,
            jitter: 0,
            continue_round: true,
        };
        tokio::time::advance(Duration::from_secs(3600)).await;
        for _ in 0..256 {
            tokio::task::yield_now().await;
        }
        assert!(runtime.inner.lock().partitions.is_empty(), "probing does not renew idle lease");
        select();
        let provider = ProviderState::new(
            Arc::new(crate::provider::tests::TestStore),
            Arc::new(llm_access_core::store::EmptyProviderRouteStore),
        );
        let collector = Collector {
            runtime: runtime.clone(),
            deps: provider.dispatch_deps(),
            proxy_store: Arc::new(llm_access_core::store::EmptyAdminProxyStore),
        };
        let mut outcome = ProbeOutcome::failure("accepted");
        let ticket = ticket(chrono::Utc::now().timestamp_millis(), 10, 1);
        outcome
            .headers
            .insert(HEADER, ticket.value.parse().expect("header"));
        outcome.ticket = Some(ticket);
        outcome.attempted = true;
        outcome.status = Some(200);
        let (accepted, _) = collector.finish_event_in_memory(
            &target,
            Some(&target.account_egress),
            epoch,
            outcome,
            20,
        );
        assert!(!accepted);
        drop(round);
        let state = runtime.inner.lock();
        assert_eq!(state.partitions.get(&id).expect("pool").slots.len(), 0);
        assert_eq!(
            state.partitions.get(&id).expect("pool").next_probe_ms,
            0,
            "old guard cannot cool down new pool"
        );
        assert_eq!(state.events.front().expect("probe event").result, "account_changed");
    }

    #[test]
    fn delayed_probe_keeps_account_ticket_and_uses_header_receipt_time() {
        use super::super::tests::{auth, key, request, ticket};
        let runtime = Arc::new(TurnStateRuntime::default());
        let mut config = llm_access_core::store::AdminRuntimeConfig::default();
        config.codex_turn_state.collection_enabled = true;
        let mut route = crate::provider::tests::codex_route_for_account("a", "token");
        let selected = runtime
            .select(
                &key("key"),
                &route,
                &auth("token"),
                &request("gpt-6-astra"),
                &HeaderMap::new(),
                &config,
            )
            .expect("valid test fixture");
        let id = selected.partition.as_ref().expect("valid test fixture");
        let target = runtime
            .inner
            .lock()
            .partitions
            .get(id)
            .expect("pool")
            .target
            .clone();
        let epoch = runtime.inner.lock().epoch;
        let provider = ProviderState::new(
            Arc::new(crate::provider::tests::TestStore),
            Arc::new(llm_access_core::store::EmptyProviderRouteStore),
        );
        let collector = Collector {
            runtime: runtime.clone(),
            deps: provider.dispatch_deps(),
            proxy_store: Arc::new(llm_access_core::store::EmptyAdminProxyStore),
        };
        route.proxy = Some(llm_access_core::store::ProviderProxyConfig {
            proxy_url: "http://127.0.0.1:10002".into(),
            proxy_username: None,
            proxy_password: None,
        });
        runtime
            .select(
                &key("key"),
                &route,
                &auth("token"),
                &request("gpt-6-astra"),
                &HeaderMap::new(),
                &config,
            )
            .expect("valid test fixture");
        let now = chrono::Utc::now().timestamp_millis();
        let received = now - 300_000;
        let mut headers = HeaderMap::new();
        headers.insert(
            "date",
            chrono::DateTime::from_timestamp_millis(received)
                .expect("valid test fixture")
                .to_rfc2822()
                .parse()
                .expect("valid test fixture"),
        );
        for (age, accepted) in [(3_700_000, false), (300_000, true)] {
            let outcome = ProbeOutcome {
                ticket: Some(ticket(now - age, 10, 1)),
                headers: headers.clone(),
                headers_received_at_ms: received,
                attempted: true,
                status: Some(200),
                ..ProbeOutcome::failure("candidate")
            };
            assert_eq!(
                collector
                    .finish_event_in_memory(
                        &target,
                        Some(&target.account_egress),
                        epoch,
                        outcome,
                        300_000
                    )
                    .0,
                accepted
            );
        }
        let selected = runtime
            .select(
                &key("key"),
                &route,
                &auth("token"),
                &request("gpt-6-astra"),
                &HeaderMap::new(),
                &config,
            )
            .expect("valid test fixture");
        assert!(
            selected.value().is_some(),
            "a proxy rebind does not invalidate an in-flight account ticket"
        );
        assert!(selected.egress.is_none(), "the main request keeps its ordinary account proxy");
        assert_eq!(selected.diagnostic["actual_proxy"]["endpoint"], "http://127.0.0.1:10002");
    }

    #[tokio::test]
    #[allow(
        clippy::await_holding_lock,
        reason = "serialize process-global upstream URL with the provider integration tests"
    )]
    async fn collection_uses_selected_proxy_and_requires_completed_response() {
        let _env = crate::CODEX_UPSTREAM_ENV_LOCK
            .lock()
            .expect("upstream environment lock");
        let now = chrono::Utc::now().timestamp();
        let mut bytes = vec![7u8; 217];
        bytes[0] = 0x80;
        bytes[1..9].copy_from_slice(&(now as u64).to_be_bytes());
        let ticket = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
        let count = Arc::new(AtomicUsize::new(0));
        let received = count.clone();
        let server_ticket = ticket.clone();
        let app = Router::new().fallback(move |headers: HeaderMap| {
            let index = received.fetch_add(1, Ordering::SeqCst);
            let ticket = server_ticket.clone();
            async move {
                assert_eq!(headers["authorization"], "Bearer fixture-token");
                assert_eq!(headers["chatgpt-account-id"], "account-a");
                assert!(
                    !headers.contains_key(HEADER),
                    "collection cannot bootstrap from a reused ticket"
                );
                let (status, body) = match index {
                    0 => (
                        200,
                        "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"\
                         input_tokens\":20,\"output_tokens\":2,\"total_tokens\":22}}}\n\n",
                    ),
                    1 => (
                        200,
                        "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"\
                         rate_limit_exceeded\"}}}\n\n",
                    ),
                    _ => (429, "limited"),
                };
                let mut response =
                    (axum::http::StatusCode::from_u16(status).expect("status"), body)
                        .into_response();
                response
                    .headers_mut()
                    .insert(HEADER, ticket.parse().expect("ticket header"));
                response
                    .headers_mut()
                    .insert("retry-after", "120".parse().expect("retry header"));
                response
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("local proxy listener");
        let address = listener.local_addr().expect("proxy address");
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("local proxy server")
        });
        let previous = std::env::var("CODEX_UPSTREAM_BASE_URL").ok();
        std::env::set_var("CODEX_UPSTREAM_BASE_URL", "http://127.0.0.1:1");
        let egress = Egress {
            id: Some("proxy-a".into()),
            name: Some("Proxy A".into()),
            proxy: Some(llm_access_core::store::ProviderProxyConfig {
                proxy_url: format!("http://{address}"),
                proxy_username: None,
                proxy_password: None,
            }),
        };
        let target = Target {
            id: "a".into(),
            generation: 1,
            credential: "credential".into(),
            account_name: "a".into(),
            model: "gpt-6-astra".into(),
            routing_override: None,
            blocks: 10,
            account_egress: egress.clone(),
        };
        let auth = CodexAuthSnapshot {
            access_token: "fixture-token".into(),
            account_id: Some("account-a".into()),
            installation_id: "fixture-installation".into(),
            is_fedramp_account: false,
        };
        let accepted = probe(&target, &auth, &egress, "0.154.0", None).await;
        let failed = probe(&target, &auth, &egress, "0.154.0", None).await;
        let limited = probe(&target, &auth, &egress, "0.154.0", None).await;
        match previous {
            Some(value) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", value),
            None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
        }
        server.abort();
        assert_eq!(
            accepted
                .ticket
                .expect("successful completed probe ticket")
                .value,
            ticket
        );
        assert_eq!((accepted.input_tokens, accepted.output_tokens), (20, 2));
        assert!(accepted.attempted && accepted.usage_reported);
        assert!(failed.attempted && !failed.usage_reported);
        assert!(failed.ticket.is_none());
        assert_eq!(failed.rejected_status, Some(429));
        assert!(limited.ticket.is_none());
        assert_eq!(limited.rejected_status, Some(429));
        assert_eq!(limited.retry_after_seconds, 120);
        assert_eq!(count.load(Ordering::SeqCst), 3);
    }
}
