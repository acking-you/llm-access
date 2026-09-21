//! Opaque envelopes and a bounded, expiry-ordered account ticket pool.

use std::{cmp::Reverse, sync::Arc};

use axum::http;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use llm_access_core::store::{CodexTurnStateConfig, TurnStateRefreshMode};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    metrics::{TicketMetrics, TicketMetricsView},
    Egress,
};

pub(super) const HEADER: &str = "x-codex-turn-state";
pub(super) const MAX_TICKETS: usize = 5;
const EXPIRY_GUARD_MS: i64 = 30_000;
const FUTURE_TOLERANCE_MS: i64 = 3_600_000;
const CLOCK_SKEW_CAP_MS: i64 = 86_400_000;

/// ccodex reports the padded Base64 length of the 57-byte envelope plus
/// 16-byte ciphertext blocks: personal 10 => 292, Team 12 => 332.
pub(super) fn expected_length(blocks: u32) -> usize {
    (57 + 16 * blocks as usize).div_ceil(3) * 4
}

/// Full values are intentionally available in authenticated admin snapshots
/// and Usage diagnostics. Public usage views omit routing diagnostics.
#[derive(Clone, Serialize)]
pub(crate) struct TicketObservation {
    pub value: String,
    pub observed_length: usize,
    pub canonical_length: Option<usize>,
    pub expected_length: usize,
    pub decoded_bytes: Option<usize>,
    pub blocks: Option<u32>,
    pub expected_blocks: u32,
    pub length_matches: bool,
    pub format_valid: bool,
    pub format_error: Option<&'static str>,
}

impl TicketObservation {
    pub(super) fn new(value: &str, expected_blocks: u32) -> Self {
        let value = value.trim();
        let parsed = Ticket::parse(value);
        let decoded_bytes = (value.len() <= 2048)
            .then(|| URL_SAFE_NO_PAD.decode(value.trim_end_matches('=')))
            .and_then(Result::ok)
            .map(|bytes| bytes.len());
        let canonical_length = decoded_bytes.map(|bytes| bytes.div_ceil(3) * 4);
        let expected_length = expected_length(expected_blocks);
        Self {
            value: value.into(),
            observed_length: value.len(),
            canonical_length,
            expected_length,
            decoded_bytes,
            blocks: parsed.as_ref().ok().map(|ticket| ticket.blocks),
            expected_blocks,
            length_matches: canonical_length == Some(expected_length),
            format_valid: parsed.is_ok(),
            format_error: parsed.err(),
        }
    }
}

#[derive(Clone)]
pub(super) struct Ticket {
    pub value: String,
    pub fingerprint: String,
    pub issued_at_ms: i64,
    pub blocks: u32,
}

impl Ticket {
    pub fn parse(value: &str) -> Result<Self, &'static str> {
        let value = value.trim();
        let core = value.trim_end_matches('=');
        if value.len() > 2048
            || value.bytes().any(|c| c.is_ascii_whitespace())
            || value.len() - core.len() > 2
        {
            return Err("invalid_state_envelope");
        }
        let raw = URL_SAFE_NO_PAD
            .decode(core)
            .map_err(|_| "invalid_state_envelope")?;
        if raw.len() < 73 || raw[0] != 0x80 || (raw.len() - 57) % 16 != 0 {
            return Err("invalid_state_envelope");
        }
        let seconds =
            u64::from_be_bytes(raw[1..9].try_into().map_err(|_| "invalid_state_envelope")?);
        if !(1_577_836_800..4_102_444_800).contains(&seconds) {
            return Err("invalid_state_envelope");
        }
        Ok(Self {
            value: value.into(),
            fingerprint: URL_SAFE_NO_PAD.encode(&Sha256::digest(value.as_bytes())[..8]),
            issued_at_ms: seconds as i64 * 1000,
            blocks: ((raw.len() - 57) / 16) as u32,
        })
    }

    fn accepted(&self, now_ms: i64, blocks: u32, config: &CodexTurnStateConfig) -> bool {
        self.blocks == blocks
            && self.issued_at_ms <= now_ms.saturating_add(FUTURE_TOLERANCE_MS)
            && now_ms
                < self
                    .issued_at_ms
                    .saturating_add(config.state_ttl_seconds as i64 * 1000 - EXPIRY_GUARD_MS)
    }
}

#[derive(Clone)]
pub(super) struct Snapshot {
    pub ticket: Ticket,
    pub egress: Egress,
    pub version: u64,
    pub source: TicketSource,
    pub suspected_invalid_at_ms: Option<i64>,
    pub metrics: Arc<parking_lot::Mutex<TicketMetrics>>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum TicketSource {
    Background,
    Business,
}

pub(super) struct Admission {
    pub outcome: &'static str,
    pub replaced_fingerprint: Option<String>,
}

impl Admission {
    pub fn accepted(&self) -> bool {
        self.outcome == "accepted"
    }
}

#[derive(Default)]
pub(super) struct Slots {
    tickets: Vec<Snapshot>,
    active_version: Option<u64>,
    last_fallback_version: Option<u64>,
    version: u64,
    clock_skew_ms: i64,
    clock_known: bool,
}

#[derive(Serialize)]
pub(crate) struct TicketStatus {
    pub ticket: TicketObservation,
    pub fingerprint: String,
    pub version: u64,
    pub blocks: u32,
    pub issued_at_ms: i64,
    pub expires_at_ms: i64,
    pub remaining_seconds: i64,
    pub usable: bool,
    pub suspected_invalid_at_ms: Option<i64>,
    pub proxy_config_id: Option<String>,
    pub proxy_name: Option<String>,
    pub source: TicketSource,
    pub active: bool,
    pub metrics: TicketMetricsView,
}

impl Slots {
    pub fn observe_time(&mut self, headers: &http::HeaderMap, now_ms: i64) {
        let date = headers
            .get(http::header::DATE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| chrono::DateTime::parse_from_rfc2822(v).ok());
        if let Some(date) = date {
            let offset = date.timestamp_millis().saturating_sub(now_ms);
            if offset.abs() <= CLOCK_SKEW_CAP_MS {
                self.clock_skew_ms = offset;
                self.clock_known = true;
            }
        }
    }

    pub fn offer(
        &mut self,
        ticket: Ticket,
        egress: Egress,
        blocks: u32,
        config: &CodexTurnStateConfig,
        now_ms: i64,
        source: TicketSource,
    ) -> Admission {
        let now = now_ms.saturating_add(self.clock_skew_ms);
        self.retain(|s| s.ticket.accepted(now, blocks, config));
        if !ticket.accepted(now, blocks, config) {
            return Admission {
                outcome: if ticket.blocks != blocks {
                    "shape_mismatch"
                } else {
                    "state_time_rejected"
                },
                replaced_fingerprint: None,
            };
        }
        if self
            .tickets
            .iter()
            .any(|s| s.ticket.fingerprint == ticket.fingerprint)
        {
            return Admission {
                outcome: "duplicate",
                replaced_fingerprint: None,
            };
        }
        // All tickets use the same TTL: issuance order is also expiry order.
        let mut replaced_fingerprint = None;
        let replacement = self
            .tickets
            .iter()
            .enumerate()
            .min_by_key(|(_, s)| {
                (s.suspected_invalid_at_ms.is_none(), s.ticket.issued_at_ms, s.version)
            })
            .filter(|(_, s)| {
                s.suspected_invalid_at_ms.is_some() || self.tickets.len() == MAX_TICKETS
            })
            .map(|(index, s)| (index, s.ticket.issued_at_ms, s.suspected_invalid_at_ms.is_some()));
        if let Some((index, issued_at_ms, suspected)) = replacement {
            if ticket.issued_at_ms < issued_at_ms
                || (ticket.issued_at_ms == issued_at_ms && !suspected)
            {
                return Admission {
                    outcome: "not_newer",
                    replaced_fingerprint: None,
                };
            }
            replaced_fingerprint = Some(self.tickets.remove(index).ticket.fingerprint);
        }
        self.version = self.version.saturating_add(1);
        self.tickets.push(Snapshot {
            ticket,
            egress,
            version: self.version,
            source,
            suspected_invalid_at_ms: None,
            metrics: Arc::default(),
        });
        self.tickets
            .sort_by_key(|s| (s.ticket.issued_at_ms, s.version));
        self.maintain(blocks, config, now_ms);
        Admission {
            outcome: "accepted",
            replaced_fingerprint,
        }
    }

    pub fn retain(&mut self, mut keep: impl FnMut(&Snapshot) -> bool) {
        self.tickets.retain(|s| keep(s));
        if self.active().is_none() {
            self.active_version = None;
        }
    }

    pub fn active(&self) -> Option<&Snapshot> {
        self.tickets
            .iter()
            .find(|s| Some(s.version) == self.active_version)
    }

    pub fn len(&self) -> usize {
        self.tickets.len()
    }

    pub fn routing_priority(
        &self,
        blocks: u32,
        config: &CodexTurnStateConfig,
        now_ms: i64,
        keep: impl Fn(&Snapshot) -> bool,
    ) -> u8 {
        self.tickets
            .iter()
            .filter(|s| {
                s.ticket
                    .accepted(now_ms.saturating_add(self.clock_skew_ms), blocks, config)
                    && keep(s)
            })
            .map(|s| u8::from(s.suspected_invalid_at_ms.is_some()))
            .min()
            .unwrap_or(2)
    }

    pub fn acquire(
        &mut self,
        blocks: u32,
        config: &CodexTurnStateConfig,
        now_ms: i64,
    ) -> Option<Snapshot> {
        self.maintain(blocks, config, now_ms);
        if self
            .tickets
            .iter()
            .any(|s| s.suspected_invalid_at_ms.is_none())
        {
            return self.active().cloned();
        }
        // Reliability, then observed first-output latency, then round-robin.
        // At most five fixed-size metrics snapshots; no request history scan.
        let selected = self.tickets.iter().max_by_key(|s| {
            (
                s.metrics.lock().rank(),
                self.last_fallback_version
                    .is_none_or(|last| s.version > last),
                Reverse(s.version),
            )
        })?;
        self.active_version = Some(selected.version);
        self.last_fallback_version = Some(selected.version);
        self.active().cloned()
    }

    /// Expire records and update the displayed active ticket without consuming
    /// a round-robin turn. Inventory, persistence, and feedback use this path.
    pub fn maintain(
        &mut self,
        blocks: u32,
        config: &CodexTurnStateConfig,
        now_ms: i64,
    ) -> Option<Snapshot> {
        let now = now_ms.saturating_add(self.clock_skew_ms);
        self.retain(|s| s.ticket.accepted(now, blocks, config));
        // Healthy tickets retain the original oldest-issued-first policy.
        // When all are marked, keep the last fallback selection for display.
        self.active_version = self
            .tickets
            .iter()
            .filter(|s| s.suspected_invalid_at_ms.is_none())
            .min_by_key(|s| (s.ticket.issued_at_ms, s.version))
            .or_else(|| self.active())
            .or_else(|| {
                self.tickets
                    .iter()
                    .min_by_key(|s| (s.ticket.issued_at_ms, s.version))
            })
            .map(|s| s.version);
        self.active().cloned()
    }

    pub fn mark_suspected_invalid(&mut self, used: &Snapshot, now_ms: i64) -> bool {
        let Some(snapshot) = self
            .tickets
            .iter_mut()
            .find(|s| s.version == used.version && s.ticket.fingerprint == used.ticket.fingerprint)
        else {
            return false;
        };
        if snapshot.suspected_invalid_at_ms.is_some() {
            return false;
        }
        snapshot.suspected_invalid_at_ms = Some(now_ms);
        true
    }

    pub fn has_suspected_invalid(&self) -> bool {
        self.tickets
            .iter()
            .any(|s| s.suspected_invalid_at_ms.is_some())
    }

    pub fn needs_collection(
        &mut self,
        blocks: u32,
        config: &CodexTurnStateConfig,
        now_ms: i64,
    ) -> bool {
        let active = self.maintain(blocks, config, now_ms);
        active.is_none()
            || self.has_suspected_invalid()
            || (config.refresh_mode == TurnStateRefreshMode::Standby
                && (self.tickets.len() < MAX_TICKETS
                    || self.tickets.first().is_some_and(|s| {
                        now_ms + self.clock_skew_ms + config.refresh_before_seconds as i64 * 1000
                            >= s.ticket.issued_at_ms + config.state_ttl_seconds as i64 * 1000
                    })))
    }

    /// An unhealthy candidate does not invalidate an admitted ticket.
    pub fn response_rejected(
        &self,
        value: Option<&str>,
        blocks: u32,
        config: &CodexTurnStateConfig,
        now_ms: i64,
    ) -> bool {
        value
            .filter(|value| !value.is_empty())
            .is_some_and(|value| {
                Ticket::parse(value)
                    .map_or(true, |t| !t.accepted(now_ms + self.clock_skew_ms, blocks, config))
            })
    }

    pub fn status(
        &self,
        snapshot: Option<&Snapshot>,
        blocks: u32,
        config: &CodexTurnStateConfig,
        now_ms: i64,
    ) -> Option<TicketStatus> {
        snapshot.map(|s| {
            let expires_at_ms = s.ticket.issued_at_ms + config.state_ttl_seconds as i64 * 1000;
            TicketStatus {
                ticket: TicketObservation::new(&s.ticket.value, blocks),
                fingerprint: s.ticket.fingerprint.clone(),
                version: s.version,
                blocks: s.ticket.blocks,
                issued_at_ms: s.ticket.issued_at_ms,
                expires_at_ms,
                remaining_seconds: ((expires_at_ms - now_ms - self.clock_skew_ms) / 1000).max(0),
                usable: s
                    .ticket
                    .accepted(now_ms + self.clock_skew_ms, blocks, config),
                proxy_config_id: s.egress.id.clone(),
                proxy_name: s.egress.name.clone(),
                source: s.source,
                suspected_invalid_at_ms: s.suspected_invalid_at_ms,
                active: Some(s.version) == self.active_version,
                metrics: s.metrics.lock().view(),
            }
        })
    }

    pub fn clock_status(&self) -> (i64, bool) {
        (self.clock_skew_ms / 1000, self.clock_known)
    }

    pub fn tickets_status(
        &self,
        blocks: u32,
        config: &CodexTurnStateConfig,
        now_ms: i64,
    ) -> Vec<TicketStatus> {
        self.tickets
            .iter()
            .filter_map(|s| self.status(Some(s), blocks, config, now_ms))
            .collect()
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct DiskSlots {
    tickets: Vec<DiskTicket>,
    active_version: Option<u64>,
    #[serde(default)]
    last_fallback_version: Option<u64>,
    version: u64,
    clock_skew_ms: i64,
    clock_known: bool,
}
#[derive(Serialize, Deserialize)]
struct DiskTicket {
    value: String,
    egress: super::persistence::DiskEgress,
    version: u64,
    source: TicketSource,
    #[serde(default)]
    suspected_invalid_at_ms: Option<i64>,
}
impl DiskSlots {
    pub(super) fn len(&self) -> usize {
        self.tickets.len()
    }
}
impl Slots {
    pub(super) fn disk_snapshot(&self) -> DiskSlots {
        DiskSlots {
            tickets: self
                .tickets
                .iter()
                .map(|s| DiskTicket {
                    value: s.ticket.value.clone(),
                    egress: (&s.egress).into(),
                    version: s.version,
                    source: s.source,
                    suspected_invalid_at_ms: s.suspected_invalid_at_ms,
                })
                .collect(),
            active_version: self.active_version,
            last_fallback_version: self.last_fallback_version,
            version: self.version,
            clock_skew_ms: self.clock_skew_ms,
            clock_known: self.clock_known,
        }
    }
    pub(super) fn restore(
        disk: DiskSlots,
        blocks: u32,
        config: &CodexTurnStateConfig,
        now: i64,
        proxies: &std::collections::HashMap<String, Egress>,
    ) -> Self {
        let mut slots = Self {
            clock_skew_ms: disk
                .clock_skew_ms
                .clamp(-CLOCK_SKEW_CAP_MS, CLOCK_SKEW_CAP_MS),
            clock_known: disk.clock_known,
            ..Self::default()
        };
        let suspect_versions: std::collections::HashMap<_, _> = disk
            .tickets
            .iter()
            .filter_map(|s| s.suspected_invalid_at_ms.map(|at| (s.version, at)))
            .collect();
        for s in disk.tickets {
            let Ok(ticket) = Ticket::parse(&s.value) else {
                continue;
            };
            let egress: Egress = s.egress.into();
            if config.bind_ticket_to_proxy
                && egress
                    .id
                    .as_ref()
                    .is_some_and(|id| proxies.get(id) != Some(&egress))
            {
                continue;
            }
            let admission = slots.offer(ticket, egress, blocks, config, now, s.source);
            if admission.accepted() {
                if let Some(added) = slots
                    .tickets
                    .iter_mut()
                    .find(|t| t.version == slots.version)
                {
                    added.version = s.version;
                }
                slots.version = slots.version.max(s.version);
            }
        }
        for snapshot in &mut slots.tickets {
            snapshot.suspected_invalid_at_ms = suspect_versions.get(&snapshot.version).copied();
        }
        slots.version = slots.version.max(disk.version);
        slots.active_version = disk.active_version;
        slots.last_fallback_version = disk.last_fallback_version;
        slots.maintain(blocks, config, now);
        slots
    }
}
