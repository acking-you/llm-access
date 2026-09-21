//! Account-bound tickets maintained by the API's shared scheduler.
//! Completed business responses and bounded probes replenish the same pool.

mod collector;
mod feedback;
mod metrics;
pub(crate) mod persistence;
mod state;
#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use axum::http::HeaderMap;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
pub(crate) use collector::refresh_provider;
pub(super) use feedback::{observe_completion, ResponseFeedback};
use llm_access_codex::types::PreparedGatewayRequest;
use llm_access_core::store::{
    AdminProxyConfig, AdminRuntimeConfig, AuthenticatedKey, CodexTurnStateConfig,
    ProviderCodexRoute, ProviderProxyConfig, ProxyGroup, TurnStateAccountMode, TurnStateFallback,
};
use llm_access_support::gc::{GcMap, GcWheel};
pub(super) use metrics::RequestMetrics;
use parking_lot::Mutex;
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use state::{
    expected_length, Slots, Snapshot, TicketObservation, TicketSource, TicketStatus, HEADER,
    MAX_TICKETS,
};
use tokio::time::Instant;

use super::{usage_meta::merge_routing_diagnostics_json, CodexAuthSnapshot, ProviderUsageMetadata};

#[derive(Clone, PartialEq, Eq)]
struct Egress {
    id: Option<String>,
    name: Option<String>,
    proxy: Option<ProviderProxyConfig>,
}

impl Egress {
    fn diagnostic(&self, proxies: &HashMap<String, Egress>) -> Value {
        let Some(proxy) = &self.proxy else {
            // HTTP clients preserve reqwest's system/environment proxy behavior.
            // No explicit binding is not proof of a direct TCP connection.
            return json!({"kind": "default", "endpoint": null, "proxy_config_id": null, "name": null});
        };
        let named = self.id.as_ref().map(|_| self).or_else(|| {
            proxies
                .values()
                .filter(|p| p.proxy.as_ref() == Some(proxy))
                .min_by_key(|p| &p.id)
        });
        let endpoint = url::Url::parse(&proxy.proxy_url).ok().and_then(|url| {
            let host = url.host()?;
            Some(match url.port_or_known_default() {
                Some(port) => format!("{}://{}:{}", url.scheme(), host, port),
                None => format!("{}://{}", url.scheme(), host),
            })
        });
        json!({"kind": "proxy", "endpoint": endpoint,
            "proxy_config_id": named.and_then(|p| p.id.as_deref()), "name": named.and_then(|p| p.name.as_deref())})
    }
}

#[derive(Clone)]
struct Target {
    id: String,
    generation: u64,
    credential: String,
    account_name: String,
    model: String,
    routing_override: Option<String>,
    blocks: u32,
    account_egress: Egress,
}

struct Partition {
    dirty: Arc<tokio::sync::Notify>,
    target: Target,
    slots: Slots,
    last_used_ms: i64,
    last_used: Instant,
    next_probe_ms: i64,
    next_sample_not_before_ms: i64,
    round: Option<collector::SamplingRound>,
    probing: bool,
    refill_requested: bool,
    probes: u64,
    accepted: u64,
    business_responses: u64,
    business_accepted: u64,
    injections: u64,
    shape_rejections: u64,
    last_result: &'static str,
    last_probe_ms: Option<i64>,
}

impl Drop for Partition {
    fn drop(&mut self) {
        self.dirty.notify_one();
    }
}

struct RuntimeState {
    config: CodexTurnStateConfig,
    groups: Vec<ProxyGroup>,
    epoch: u64,
    next_generation: u64,
    partitions: GcMap<String, Partition>,
    proxies: HashMap<String, Egress>,
    rejections: GcMap<String, (u16, i64)>,
    events: VecDeque<ProbeEvent>,
    keys: GcMap<String, KeyStatus>,
    totals: ProbeTotals,
    last_inventory_ms: Option<i64>,
}

#[cfg(test)]
impl Default for RuntimeState {
    fn default() -> Self {
        TurnStateRuntime::new(GcWheel::new()).inner.into_inner()
    }
}

pub(crate) struct TurnStateRuntime {
    inner: Mutex<RuntimeState>,
    refresh_waker: std::sync::OnceLock<Arc<tokio::sync::Notify>>,
    dirty: Arc<tokio::sync::Notify>,
    persistence: persistence::Persistence,
}

#[cfg(test)]
impl Default for TurnStateRuntime {
    fn default() -> Self {
        Self::new(GcWheel::new())
    }
}

#[derive(Default, Serialize)]
struct ProbeTotals {
    probes: u64,
    accepted: u64,
    input_tokens: u64,
    output_tokens: u64,
    usage_missing_events: u64,
    business_responses: u64,
    business_accepted: u64,
}

#[derive(Clone, Serialize)]
pub(crate) struct ProbeSelection {
    round_id: String,
    attempt: u32,
    proxy_group_id: Option<String>,
    weight: u32,
    total_weight: u64,
    draw: u64,
}

#[derive(Clone, Serialize)]
pub(crate) struct ProbeEvent {
    ticket: Option<TicketObservation>,
    proxy: Option<Value>,
    event_id: String,
    selection: Option<ProbeSelection>,
    issued_at_ms: Option<i64>,
    expires_at_ms: Option<i64>,
    source: TicketSource,
    request_kind: String,
    is_compact: bool,
    fingerprint: Option<String>,
    replaced_fingerprint: Option<String>,
    refresh_trigger_fingerprint: Option<String>,
    refill_requested: bool,
    pool_size: usize,
    attempted: bool,
    usage_missing: bool,
    at_ms: i64,
    account_name: String,
    model: String,
    proxy_config_id: Option<String>,
    proxy_name: Option<String>,
    result: &'static str,
    http_status: Option<u16>,
    blocks: Option<u32>,
    duration_ms: u64,
    input_tokens: u64,
    input_cached_tokens: u64,
    output_tokens: u64,
}

#[derive(Clone, Serialize)]
struct KeyStatus {
    key_id: String,
    key_name: String,
    enabled: bool,
    injected_requests: u64,
    missed_requests: u64,
    disabled_requests: u64,
    compact_requests: u64,
    compact_injected_requests: u64,
    last_seen_ms: i64,
    #[serde(skip)]
    last_seen: Instant,
}

#[derive(Serialize)]
struct PartitionStatus {
    id: String,
    account_name: String,
    model: String,
    expected_blocks: u32,
    expected_length: usize,
    active: Option<TicketStatus>,
    tickets: Vec<TicketStatus>,
    ticket_count: usize,
    ticket_capacity: usize,
    collecting: bool,
    refill_requested: bool,
    next_probe_at_ms: i64,
    sampling_round: Option<collector::SamplingRound>,
    last_probe_at_ms: Option<i64>,
    last_used_at_ms: i64,
    gc_expires_at_ms: i64,
    gc_remaining_seconds: u64,
    last_result: &'static str,
    probes: u64,
    accepted: u64,
    business_responses: u64,
    business_accepted: u64,
    injections: u64,
    shape_rejections: u64,
    clock_skew_seconds: i64,
    clock_known: bool,
    rejected_status: Option<u16>,
}

#[derive(Clone)]
pub(super) struct Injection {
    key_id: String,
    partition: Option<String>,
    generation: u64,
    credential: Option<String>,
    expected_blocks: u32,
    snapshot: Option<Snapshot>,
    pub egress: Option<Option<ProviderProxyConfig>>,
    diagnostic: Value,
    response_egress: Egress,
    epoch: u64,
}

impl Injection {
    pub fn requires_model_fallback(&self) -> bool {
        self.diagnostic["enabled"] == true
            && self.snapshot.is_none()
            && self.diagnostic["state_fallback"] == "model_chain"
    }

    pub fn mark_websocket(&mut self) {
        self.diagnostic["transport"] = json!("websocket");
        if self.response_egress.proxy.is_none() {
            // The native WebSocket connector explicitly opens TCP without
            // consulting HTTP proxy environment variables.
            self.diagnostic["actual_proxy"]["kind"] = json!("direct");
        }
        if self.diagnostic["account_proxy"]["kind"] == "default" {
            self.diagnostic["account_proxy"]["kind"] = json!("direct");
        }
    }

    pub fn value(&self) -> Option<&str> {
        self.snapshot.as_ref().map(|s| s.ticket.value.as_str())
    }

    pub fn capture(&self, runtime: &TurnStateRuntime, meta: &mut ProviderUsageMetadata) {
        meta.codex_turn_state_feedback = None;
        meta.codex_turn_state_metrics = self
            .snapshot
            .as_ref()
            .map(|snapshot| Arc::new(RequestMetrics::new(snapshot.metrics.clone())));
        let mut state = runtime.inner.lock();
        if let Some(mut key) = state.keys.get_mut(&self.key_id) {
            if self.diagnostic["is_compact"] == true {
                key.compact_requests += 1;
                key.compact_injected_requests += u64::from(self.snapshot.is_some());
            }
            if self.snapshot.is_some() {
                key.injected_requests += 1;
            } else if !key.enabled {
                key.disabled_requests += 1;
            } else {
                key.missed_requests += 1;
            }
        }
        if self.snapshot.is_some() {
            if let Some(mut p) = self
                .partition
                .as_ref()
                .and_then(|id| state.partitions.get_mut(id))
                .filter(|p| p.target.generation == self.generation)
            {
                p.injections += 1;
            }
        }
        drop(state);
        merge_routing_diagnostics_json(
            meta,
            &json!({"codex_turn_state": self.diagnostic}).to_string(),
        );
        super::usage_meta::append_routing_diagnostic_event(
            meta,
            "codex_turn_state_attempts",
            self.diagnostic.clone(),
        );
    }

    pub fn bind_websocket_egress(
        &mut self,
        proxy: &Option<ProviderProxyConfig>,
    ) -> Result<(), &'static str> {
        if self
            .egress
            .as_ref()
            .is_some_and(|selected| selected != proxy)
        {
            // A fresh selection changed while connecting. Never silently send
            // a bound ticket on a different proxy or skip its injection.
            return Err("websocket_egress_mismatch");
        }
        self.diagnostic["transport"] = json!("websocket");
        if self.response_egress.proxy != *proxy {
            self.response_egress = Egress {
                id: None,
                name: None,
                proxy: proxy.clone(),
            };
            self.diagnostic["actual_proxy"] = self.response_egress.diagnostic(&HashMap::new());
        }
        self.diagnostic["proxy_binding_applied"] =
            json!(self.egress.is_some() && self.snapshot.is_some());
        self.mark_websocket();
        Ok(())
    }

    pub fn capture_connect_failure(&self, meta: &mut ProviderUsageMetadata) {
        let mut diagnostic = self.diagnostic.clone();
        diagnostic["injected"] = json!(false);
        diagnostic["proxy_binding_applied"] = json!(false);
        diagnostic["outcome"] = json!("websocket_upstream_handshake_failed");
        merge_routing_diagnostics_json(meta, &json!({"codex_turn_state": diagnostic}).to_string());
        super::usage_meta::append_routing_diagnostic_event(
            meta,
            "codex_turn_state_attempts",
            diagnostic,
        );
    }

    pub fn apply_http(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match self.value() {
            Some(value) => {
                let mut headers = HeaderMap::new();
                // RequestBuilder::header appends; headers replaces all prior values.
                headers.insert(HEADER, value.parse().expect("validated ticket header"));
                request.headers(headers)
            },
            None => request,
        }
    }

    pub fn apply_body(&self, body: &mut Value, websocket: bool) {
        if let Some(value) = self.value() {
            if websocket {
                if !body.get("client_metadata").is_some_and(Value::is_object) {
                    body["client_metadata"] = json!({});
                }
                body["client_metadata"][HEADER] = json!(value);
            } else if let Some(metadata) = body
                .get_mut("client_metadata")
                .and_then(Value::as_object_mut)
            {
                // HTTP owns this value in its request header. Do not send a conflicting body
                // value.
                metadata.remove(HEADER);
            }
        }
    }
}

impl TurnStateRuntime {
    pub(crate) fn new(gc: Arc<GcWheel>) -> Self {
        Self {
            inner: Mutex::new(RuntimeState {
                config: CodexTurnStateConfig::default(),
                groups: Vec::new(),
                epoch: 0,
                next_generation: 0,
                partitions: GcMap::new(gc.clone()),
                rejections: GcMap::new(gc.clone()),
                keys: GcMap::new(gc),
                proxies: HashMap::new(),
                events: VecDeque::new(),
                totals: ProbeTotals::default(),
                last_inventory_ms: None,
            }),
            refresh_waker: std::sync::OnceLock::new(),
            dirty: Arc::new(tokio::sync::Notify::new()),
            persistence: persistence::Persistence::default(),
        }
    }

    fn wake_collector(&self) {
        if let Some(waker) = self.refresh_waker.get() {
            waker.notify_one();
        }
    }

    pub(crate) fn configure(&self, config: &AdminRuntimeConfig) {
        let mut state = self.inner.lock();
        if state.config != config.codex_turn_state || state.groups != config.proxy_groups {
            let shape_changed = state.config.account_mode != config.codex_turn_state.account_mode
                || state.config.baseline_blocks != config.codex_turn_state.baseline_blocks
                || state.config.team_blocks != config.codex_turn_state.team_blocks;
            let idle_changed =
                state.config.idle_lifetime_seconds != config.codex_turn_state.idle_lifetime_seconds;
            let idle = Duration::from_secs(config.codex_turn_state.idle_lifetime_seconds);
            if idle_changed {
                // Only extend references: slots already holding an Arc drain at
                // their original deadline, even when the policy gets shorter.
                for p in state.partitions.values() {
                    state.partitions.renew(&p.target.id, p.last_used + idle);
                    state
                        .rejections
                        .renew(&p.target.credential, p.last_used + idle);
                }
                for k in state.keys.values() {
                    state.keys.renew(&k.key_id, k.last_seen + idle);
                }
            }
            for mut p in state.partitions.values_mut() {
                p.round = None;
                p.target.model = config.codex_turn_state.collection_model.clone();
                if shape_changed {
                    p.slots = Slots::default();
                    p.next_probe_ms = p.next_sample_not_before_ms;
                }
            }
            state.epoch = state.epoch.wrapping_add(1);
            state.config = config.codex_turn_state.clone();
            state.groups = config.proxy_groups.clone();
            self.dirty.notify_one();
        }
    }

    /// Proxy edits affect ticket validity only when proxy binding is enabled.
    pub(crate) fn invalidate_proxies(&self) {
        let _changed = persistence::DirtyOnDrop(&self.dirty);
        let mut state = self.inner.lock();
        state.proxies.clear();
        if state.config.bind_ticket_to_proxy {
            state.epoch = state.epoch.wrapping_add(1);
            for mut p in state.partitions.values_mut() {
                p.slots.retain(|s| s.egress.id.is_none());
            }
        }
    }

    pub(crate) fn update_proxies(&self, proxies: Vec<AdminProxyConfig>) {
        let proxies: HashMap<_, _> = proxies
            .into_iter()
            .filter(|p| p.status == "active")
            .map(|p| {
                (p.id.clone(), Egress {
                    id: Some(p.id),
                    name: Some(p.name),
                    proxy: Some(ProviderProxyConfig {
                        proxy_url: p.proxy_url,
                        proxy_username: p.proxy_username,
                        proxy_password: p.proxy_password,
                    }),
                })
            })
            .collect();
        let mut state = self.inner.lock();
        if state.proxies != proxies {
            if state.config.bind_ticket_to_proxy {
                state.epoch = state.epoch.wrapping_add(1);
                for mut p in state.partitions.values_mut() {
                    p.slots.retain(|s| {
                        s.egress
                            .id
                            .as_ref()
                            .is_none_or(|id| proxies.get(id) == Some(&s.egress))
                    });
                }
            }
            state.proxies = proxies;
            self.dirty.notify_one();
        }
    }

    /// Snapshot account health without consuming tickets or renewing idle
    /// accounts. Admission uses this ahead of affinity, then applies capacity.
    pub(super) fn routing_priorities(
        &self,
        headers: &HeaderMap,
        config: &AdminRuntimeConfig,
    ) -> std::collections::HashMap<String, u8> {
        self.configure(config);
        let now = chrono::Utc::now().timestamp_millis();
        let routing_override = super::codex_auth::codex_account_routing_override(headers);
        let state = self.inner.lock();
        let mut priorities = std::collections::HashMap::<String, u8>::new();
        for p in state.partitions.values() {
            if p.target.routing_override != routing_override
                || state
                    .rejections
                    .get(&p.target.credential)
                    .is_some_and(|r| r.1 > now)
            {
                continue;
            }
            let priority =
                p.slots
                    .routing_priority(p.target.blocks, &state.config, now, |snapshot| {
                        !state.config.bind_ticket_to_proxy
                            || snapshot
                                .egress
                                .id
                                .as_ref()
                                .is_none_or(|id| state.proxies.get(id) == Some(&snapshot.egress))
                    });
            priorities
                .entry(p.target.account_name.clone())
                .and_modify(|value| *value = (*value).min(priority))
                .or_insert(priority);
        }
        priorities
    }

    pub(super) fn select(
        &self,
        key: &AuthenticatedKey,
        route: &ProviderCodexRoute,
        auth: &CodexAuthSnapshot,
        prepared: &PreparedGatewayRequest,
        headers: &HeaderMap,
        config: &AdminRuntimeConfig,
    ) -> Result<Injection, &'static str> {
        self.configure(config);
        let _changed = persistence::DirtyOnDrop(&self.dirty);
        let now = chrono::Utc::now().timestamp_millis();
        let model = prepared.model.as_deref().unwrap_or_default();
        let mut diagnostic = json!({"enabled": key.codex_turn_state_enabled, "injected": false,
            "outcome": "ticket_unavailable", "account_name": route.account_name, "model": model});
        let (request_kind, is_compact, is_guardian) = classify_request(prepared, headers);
        diagnostic["request_kind"] = json!(request_kind);
        diagnostic["is_compact"] = json!(is_compact);
        diagnostic["is_guardian"] = json!(is_guardian);
        diagnostic["transport"] = json!("http");
        let mut state = self.inner.lock();
        let touched = Instant::now();
        let deadline = touched + Duration::from_secs(state.config.idle_lifetime_seconds);
        let routing_override = super::codex_auth::codex_account_routing_override(headers);
        let credential = digest_parts(&[
            &auth.access_token,
            auth.account_id.as_deref().unwrap_or_default(),
            &route.rpm_identity,
            &super::codex_auth::codex_upstream_base_url(),
            routing_override.as_deref().unwrap_or_default(),
        ]);
        let id = digest_parts(&[
            &route.account_name,
            auth.account_id.as_deref().unwrap_or_default(),
            &super::codex_auth::codex_upstream_base_url(),
            routing_override.as_deref().unwrap_or_default(),
        ]);
        let policy = state.config.clone();
        let blocks = expected_blocks(&policy, auth);
        let credential_changed = state
            .partitions
            .get(&id)
            .is_some_and(|p| p.target.credential != credential);
        if credential_changed {
            // Tickets belong to the stable account partition, not its rotating
            // OAuth access token. Only invalidate in-flight publication rights.
            state.epoch = state.epoch.wrapping_add(1);
            state.next_generation = state.next_generation.wrapping_add(1);
            let generation = state.next_generation;
            if let Some(mut p) = state.partitions.get_mut(&id) {
                p.target.credential.clone_from(&credential);
                p.target.generation = generation;
                p.probing = false;
                p.round = None;
                p.next_probe_ms = p.next_sample_not_before_ms;
            }
        }
        state.partitions.renew(&id, deadline);
        if !state.partitions.contains_key(&id)
            && state.partitions.len() < policy.max_sessions as usize
        {
            state.next_generation = state.next_generation.wrapping_add(1);
            let generation = state.next_generation;
            state.partitions.insert(
                id.clone(),
                Partition {
                    dirty: self.dirty.clone(),
                    target: Target {
                        id: id.clone(),
                        generation,
                        credential: credential.clone(),
                        account_name: route.account_name.clone(),
                        model: policy.collection_model.clone(),
                        routing_override,
                        blocks,
                        account_egress: Egress {
                            id: None,
                            name: None,
                            proxy: route.proxy.clone(),
                        },
                    },
                    slots: Slots::default(),
                    last_used_ms: now,
                    last_used: touched,
                    next_probe_ms: 0,
                    next_sample_not_before_ms: 0,
                    round: None,
                    probing: false,
                    refill_requested: false,
                    probes: 0,
                    accepted: 0,
                    business_responses: 0,
                    business_accepted: 0,
                    injections: 0,
                    shape_rejections: 0,
                    last_result: "waiting_for_collection",
                    last_probe_ms: None,
                },
                deadline,
            );
        }
        if state
            .rejections
            .get(&credential)
            .is_some_and(|value| value.1 <= now)
        {
            state.rejections.remove(&credential);
        }
        state.rejections.renew(&credential, deadline);
        let rejected = state.rejections.get(&credential).map(|value| *value);
        let RuntimeState {
            partitions,
            proxies,
            ..
        } = &mut *state;
        let snapshot = partitions.get_mut(&id).and_then(|mut p| {
            p.last_used_ms = now;
            p.last_used = touched;
            p.target.blocks = blocks;
            p.target.model = policy.collection_model.clone();
            // Account proxy changes do not invalidate account-owned tickets.
            p.target.account_egress.proxy = route.proxy.clone();
            if policy.bind_ticket_to_proxy {
                p.slots.retain(|s| {
                    s.egress
                        .id
                        .as_ref()
                        .is_none_or(|id| proxies.get(id) == Some(&s.egress))
                });
            }
            if key.codex_turn_state_enabled && rejected.is_none() {
                p.slots.acquire(blocks, &policy, now)
            } else {
                None
            }
        });
        let response_egress = if let Some(s) = &snapshot {
            let selected = if policy.bind_ticket_to_proxy {
                s.egress.clone()
            } else {
                Egress {
                    id: None,
                    name: None,
                    proxy: route.proxy.clone(),
                }
            };
            diagnostic = json!({"enabled": true, "injected": true, "outcome": "injected", "account_name": route.account_name,
                "ticket": TicketObservation::new(&s.ticket.value, blocks),
                "model": model, "version": s.version, "fingerprint": s.ticket.fingerprint, "blocks": s.ticket.blocks,
                "issued_at_ms": s.ticket.issued_at_ms, "expires_at_ms": s.ticket.issued_at_ms + policy.state_ttl_seconds as i64 * 1000,
                "request_kind": request_kind, "is_compact": is_compact, "is_guardian": is_guardian, "transport": "http", "ticket_source": s.source, "suspected_invalid_at_ms": s.suspected_invalid_at_ms, "suspected_ticket_last_resort": s.suspected_invalid_at_ms.is_some(), "collection_proxy_config_id": s.egress.id, "proxy_config_id": selected.id, "proxy_name": selected.name});
            selected
        } else {
            diagnostic["outcome"] = json!(if !key.codex_turn_state_enabled {
                "key_disabled"
            } else if rejected.is_some() {
                "account_paused"
            } else {
                "ticket_unavailable"
            });
            Egress {
                id: None,
                name: None,
                proxy: route.proxy.clone(),
            }
        };
        diagnostic["collection_enabled"] = json!(policy.collection_enabled);
        diagnostic["expected_blocks"] = json!(blocks);
        diagnostic["expected_length"] = json!(expected_length(blocks));
        diagnostic["bind_ticket_to_proxy"] = json!(policy.bind_ticket_to_proxy);
        diagnostic["proxy_binding_applied"] =
            json!(policy.bind_ticket_to_proxy && snapshot.is_some());
        diagnostic["refresh_mode"] = json!(policy.refresh_mode);
        diagnostic["state_fallback"] = json!(policy.state_fallback);
        diagnostic["collection_proxy_group_id"] = json!(policy.proxy_group_id);
        diagnostic["actual_proxy"] = response_egress.diagnostic(&state.proxies);
        diagnostic["account_proxy"] = Egress {
            id: None,
            name: None,
            proxy: route.proxy.clone(),
        }
        .diagnostic(&state.proxies);
        if let Some(s) = &snapshot {
            diagnostic["collection_proxy"] = s.egress.diagnostic(&state.proxies);
        }
        state.keys.renew(&key.key_id, deadline);
        if !state.keys.contains_key(&key.key_id) && state.keys.len() < 4096 {
            state.keys.insert(
                key.key_id.clone(),
                KeyStatus {
                    key_id: key.key_id.clone(),
                    key_name: key.key_name.clone(),
                    enabled: key.codex_turn_state_enabled,
                    injected_requests: 0,
                    missed_requests: 0,
                    disabled_requests: 0,
                    compact_requests: 0,
                    compact_injected_requests: 0,
                    last_seen_ms: now,
                    last_seen: touched,
                },
                deadline,
            );
        }
        if let Some(mut entry) = state.keys.get_mut(&key.key_id) {
            entry.key_name = key.key_name.clone();
            entry.enabled = key.codex_turn_state_enabled;
            entry.last_seen_ms = now;
            entry.last_seen = touched;
        }
        if key.codex_turn_state_enabled
            && snapshot.is_none()
            && policy.state_fallback == TurnStateFallback::Strict
        {
            if let Some(mut k) = state.keys.get_mut(&key.key_id) {
                k.missed_requests += 1;
                k.compact_requests += u64::from(is_compact);
            }
            return Err("state_unavailable");
        }
        Ok(Injection {
            key_id: key.key_id.clone(),
            generation: state.partitions.get(&id).map_or(0, |p| p.target.generation),
            partition: Some(id),
            credential: Some(credential),
            expected_blocks: blocks,
            egress: snapshot
                .as_ref()
                .filter(|_| policy.bind_ticket_to_proxy)
                .map(|_| response_egress.proxy.clone()),
            snapshot,
            diagnostic,
            response_egress,
            epoch: state.epoch,
        })
    }

    pub(super) fn observe(
        self: &std::sync::Arc<Self>,
        injection: &Injection,
        headers: &HeaderMap,
        status: u16,
        meta: &mut ProviderUsageMetadata,
    ) {
        if !(200..300).contains(&status) && status != 499 {
            if let Some(metrics) = &meta.codex_turn_state_metrics {
                metrics.failure();
            }
        }
        if injection.partition.is_none() || meta.codex_turn_state_feedback.is_some() {
            return;
        }
        let mut diagnostic = injection.diagnostic.clone();
        diagnostic["response_state_present"] = json!(headers.contains_key(HEADER));
        diagnostic["upstream_status"] = json!(status);
        meta.codex_turn_state_feedback = Some(std::sync::Arc::new(ResponseFeedback::new(
            self.clone(),
            injection.clone(),
            headers,
            status,
        )));
        merge_routing_diagnostics_json(meta, &json!({"codex_turn_state": diagnostic}).to_string());
    }

    pub(crate) fn status(&self, config: &AdminRuntimeConfig) -> Value {
        self.configure(config);
        let now = chrono::Utc::now().timestamp_millis();
        let mut state = self.inner.lock();
        let policy = state.config.clone();
        let rejections: HashMap<_, _> = state
            .rejections
            .values()
            .map(|entry| (entry.key().clone(), *entry))
            .collect();
        let mut partitions: Vec<_> = state
            .partitions
            .values_mut()
            .map(|mut p| {
                let blocks = p.target.blocks;
                p.slots.maintain(blocks, &policy, now);
                let (clock_skew_seconds, clock_known) = p.slots.clock_status();
                PartitionStatus {
                    id: p.target.id.clone(),
                    account_name: p.target.account_name.clone(),
                    model: p.target.model.clone(),
                    expected_blocks: p.target.blocks,
                    expected_length: expected_length(p.target.blocks),
                    active: p
                        .slots
                        .status(p.slots.active(), p.target.blocks, &policy, now),
                    tickets: p.slots.tickets_status(p.target.blocks, &policy, now),
                    ticket_count: p.slots.len(),
                    ticket_capacity: MAX_TICKETS,
                    collecting: p.probing,
                    refill_requested: p.refill_requested,
                    next_probe_at_ms: p.next_probe_ms,
                    sampling_round: p.round.clone(),
                    last_probe_at_ms: p.last_probe_ms,
                    last_used_at_ms: p.last_used_ms,
                    gc_expires_at_ms: now + p.remaining().as_millis() as i64,
                    gc_remaining_seconds: p.remaining().as_secs(),
                    last_result: p.last_result,
                    probes: p.probes,
                    accepted: p.accepted,
                    business_responses: p.business_responses,
                    business_accepted: p.business_accepted,
                    injections: p.injections,
                    shape_rejections: p.shape_rejections,
                    clock_skew_seconds,
                    clock_known,
                    rejected_status: rejections
                        .get(&p.target.credential)
                        .filter(|(_, until)| *until > now)
                        .map(|(status, _)| *status),
                }
            })
            .collect();
        partitions.sort_by(|a, b| (&a.account_name, &a.model).cmp(&(&b.account_name, &b.model)));
        let mut keys: Vec<_> = state.keys.values().map(|k| k.clone()).collect();
        keys.sort_by(|a, b| a.key_name.cmp(&b.key_name));
        let persistence = self.persistence.status();
        json!({"config": policy, "proxy_groups": state.groups, "storage": if persistence["enabled"] == true {"local_disk"} else {"memory"}, "persistence": persistence, "scheduler": "api_background_refresh",
            "sessions": partitions, "keys": keys, "recent_events": state.events, "totals": state.totals,
            "gc": {"driver": "shared_timing_wheel", "tick_seconds": 1, "accounts_reclaimed": state.partitions.reclaimed(), "keys_reclaimed": state.keys.reclaimed()},
            "scheduler_last_scan_at_ms": state.last_inventory_ms, "available_proxy_ids": state.proxies.keys().collect::<Vec<_>>()})
    }
}

fn collection_egresses(state: &RuntimeState, account: &Egress) -> Vec<Egress> {
    let Some(id) = &state.config.proxy_group_id else {
        return vec![account.clone()];
    };
    state
        .groups
        .iter()
        .find(|group| &group.id == id && group.enabled)
        .into_iter()
        .flat_map(|group| {
            group
                .proxy_config_ids
                .iter()
                .filter(|id| group.weight(id) > 0)
        })
        .filter_map(|id| state.proxies.get(id).cloned())
        .collect()
}

fn digest_parts(parts: &[&str]) -> String {
    let mut digest = Sha256::new();
    for part in parts {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part.as_bytes());
    }
    URL_SAFE_NO_PAD.encode(digest.finalize())
}

fn expected_blocks(config: &CodexTurnStateConfig, auth: &CodexAuthSnapshot) -> u32 {
    match config.account_mode {
        TurnStateAccountMode::Personal => config.baseline_blocks,
        TurnStateAccountMode::Team => config.team_blocks,
        TurnStateAccountMode::Auto => {
            let claims = auth
                .access_token
                .split('.')
                .nth(1)
                .and_then(|s| URL_SAFE_NO_PAD.decode(s).ok())
                .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
            let hint = claims
                .as_ref()
                .and_then(|v| v.get("https://api.openai.com/auth"));
            let same_account = hint
                .and_then(|v| v.get("chatgpt_account_id"))
                .and_then(Value::as_str)
                == auth.account_id.as_deref();
            let team = hint
                .and_then(|v| v.get("chatgpt_plan_type"))
                .and_then(Value::as_str)
                .is_some_and(|plan| {
                    matches!(plan.to_ascii_lowercase().as_str(), "team" | "business")
                });
            if same_account && team {
                config.team_blocks
            } else {
                config.baseline_blocks
            }
        },
    }
}

pub(super) fn classify_request(
    prepared: &PreparedGatewayRequest,
    headers: &HeaderMap,
) -> (&'static str, bool, bool) {
    let compact_path = prepared
        .upstream_path
        .split('?')
        .next()
        .is_some_and(|path| path.ends_with("/compact"));
    let compact_body = serde_json::from_slice::<Value>(&prepared.request_body)
        .ok()
        .is_some_and(|body| {
            body.get("compaction_trigger").is_some()
                || body
                    .get("input")
                    .and_then(Value::as_array)
                    .is_some_and(|items| {
                        items
                            .iter()
                            .any(|item| item["type"] == "compaction_trigger")
                    })
                || body
                    .pointer("/client_metadata/request_kind")
                    .and_then(Value::as_str)
                    == Some("compaction")
        });
    let compact_header = headers
        .get("x-codex-turn-metadata")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| serde_json::from_str::<Value>(v).ok())
        .is_some_and(|v| v["request_kind"] == "compaction");
    let compact = compact_path || compact_body || compact_header;
    let guardian = prepared.guardian_role.is_some();
    let kind = if compact {
        "compact"
    } else if guardian {
        "guardian"
    } else if prepared.upstream_path.split('?').next() == Some("/v1/responses") {
        "generation"
    } else {
        "other"
    };
    (kind, compact, guardian)
}

pub(super) fn capture_request_classification(
    meta: &mut ProviderUsageMetadata,
    prepared: &PreparedGatewayRequest,
    headers: &HeaderMap,
) {
    let (kind, compact, guardian) = classify_request(prepared, headers);
    let mut diagnostic = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or_else(|| json!({}));
    if !diagnostic["codex_turn_state"].is_object() {
        diagnostic["codex_turn_state"] = json!({});
    }
    diagnostic["codex_turn_state"]["request_kind"] = json!(kind);
    diagnostic["codex_turn_state"]["is_compact"] = json!(compact);
    diagnostic["codex_turn_state"]["is_guardian"] = json!(guardian);
    meta.routing_diagnostics_json = Some(diagnostic.to_string());
}

/// Native metadata events carry HTTP-shaped headers, including array values.
pub(super) fn websocket_state_headers(text: &str) -> Option<HeaderMap> {
    let value: Value = serde_json::from_str(text).ok()?;
    if !matches!(
        value.get("type").and_then(Value::as_str),
        Some("response.metadata" | "codex.response.metadata")
    ) {
        return None;
    }
    let mut headers = HeaderMap::new();
    for (name, mut value) in value.get("headers")?.as_object()? {
        let canonical = if name.eq_ignore_ascii_case(HEADER) {
            HEADER
        } else if name.eq_ignore_ascii_case("date") {
            "date"
        } else {
            continue;
        };
        while let Value::Array(items) = value {
            value = items.first()?;
        }
        if let Some(value) = value.as_str().and_then(|v| v.parse().ok()) {
            headers.insert(canonical, value);
        }
    }
    headers.contains_key(HEADER).then_some(headers)
}
