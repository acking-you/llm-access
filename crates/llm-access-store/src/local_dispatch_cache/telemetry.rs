//! Public observability records and internal job counters.

use std::{
    sync::{
        atomic::{AtomicI64, AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use arc_swap::ArcSwap;
use llm_access_core::store::DispatchLayerSample;

use super::unix_ms;

/// Runtime knobs for the background catch-up actor.
///
/// The request path does not wait on these intervals. Catch-up skips when the
/// shared Valkey generation is unchanged. Token reconcile uses the dirty ZSET
/// as a bounded account-name index rather than scanning Postgres.
#[derive(Debug, Clone)]
pub struct DispatchCacheConfig {
    /// Valkey-generation catch-up interval.
    pub routing_refresh: Duration,
    /// Incremental token catch-up from the Valkey dirty ZSET.
    pub token_reconcile: Duration,
    /// Authoritative Postgres token full-scan interval.
    pub token_full_scan: Duration,
    /// Whether a successful durable hydrate should seed request-cache entries
    /// and refresh inventories in Valkey.
    pub valkey_mirror: bool,
}

impl Default for DispatchCacheConfig {
    fn default() -> Self {
        Self {
            routing_refresh: Duration::from_secs(2 * 60),
            token_reconcile: Duration::from_secs(15),
            token_full_scan: Duration::from_secs(15 * 60),
            valkey_mirror: true,
        }
    }
}

/// Operator-facing replica counters. No payloads.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct DispatchCacheStats {
    /// Replica is serving reads (always true once attached).
    pub ready: bool,
    /// At least one successful Postgres hydrate completed.
    pub hydrated: bool,
    /// LRU working-set algorithm name.
    pub algorithm: &'static str,
    /// Entries the LRU will not drop.
    pub pinned: &'static str,
    /// Routing epoch.
    pub routing_epoch: u64,
    /// Token epoch.
    pub token_epoch: u64,
    /// Last hydrate finish, Unix ms.
    pub hydrated_at_ms: i64,
    /// `now - hydrated_at`.
    pub routing_lag_ms: i64,
    /// Kiro account count in the working set.
    pub kiro_accounts: u64,
    /// Codex account count in the working set.
    pub codex_accounts: u64,
    /// Token blob count.
    pub tokens: u64,
    /// Key count.
    pub keys: u64,
    /// Kiro accounts kept fail-closed because routing configuration is invalid.
    pub kiro_routing_errors: u64,
    /// Codex accounts kept fail-closed because routing configuration is
    /// invalid.
    pub codex_routing_errors: u64,
    /// Anthropic channels kept fail-closed because routing configuration is
    /// invalid.
    pub anthropic_routing_errors: u64,
    /// Last hydrate error summary, bounded for operator output.
    pub last_hydrate_error: Option<String>,
    /// Approximate dispatch-replica allocation estimate.
    pub estimated_bytes: u64,
    /// Highest sampled working-set estimate since process start.
    pub peak_estimated_bytes: u64,
    /// Live budget.
    pub max_bytes: u64,
    /// Estimated bytes split by replica object family.
    pub memory: DispatchMemoryBreakdown,
    /// Bearer lookups served from memory.
    pub auth_hits: u64,
    /// Bearer lookups that missed memory.
    pub auth_misses: u64,
    /// In-process bearer lookup cumulative time at microsecond precision.
    pub auth_lookup_total_us: u64,
    /// Average bearer lookup time.
    pub auth_lookup_avg_us: u64,
    /// Slowest bearer lookup.
    pub auth_lookup_max_us: u64,
    /// Most recent bearer lookup time.
    pub auth_lookup_last_us: u64,
    /// Candidate resolves served from memory.
    pub resolve_hits: u64,
    /// Candidate resolves that missed selected views.
    pub resolve_misses: u64,
    /// Candidate resolve cumulative time at microsecond precision.
    pub resolve_total_us: u64,
    /// Average candidate resolve time.
    pub resolve_avg_us: u64,
    /// Slowest candidate resolve.
    pub resolve_max_us: u64,
    /// Most recent candidate resolve time.
    pub resolve_last_us: u64,
    /// Per-layer visit, hit, terminal, and latency counters.
    pub resolve_layers: Vec<DispatchLayerStats>,
    /// Lazy fills completed from Valkey.
    pub valkey_fills: u64,
    /// Lazy fills completed from Postgres.
    pub postgres_fills: u64,
    /// Cumulative Valkey fill time.
    pub valkey_fill_ms: u64,
    /// Cumulative Valkey fill time without millisecond rounding.
    pub valkey_fill_us: u64,
    /// Slowest Valkey fill.
    pub valkey_fill_max_us: u64,
    /// Most recent Valkey fill.
    pub valkey_fill_last_us: u64,
    /// Cumulative Postgres fill time.
    pub postgres_fill_ms: u64,
    /// Cumulative Postgres fill time without millisecond rounding.
    pub postgres_fill_us: u64,
    /// Slowest Postgres fill.
    pub postgres_fill_max_us: u64,
    /// Most recent Postgres fill.
    pub postgres_fill_last_us: u64,
    /// Successful full hydrates.
    pub hydrates: u64,
    /// Catch-up ticks skipped because configured Valkey generations were
    /// unchanged.
    pub hydrate_skips: u64,
    /// Last actor action: `postgres`, `mirror`, or `skipped`.
    pub last_hydrate_source: Option<String>,
    /// Duration of the last full hydrate.
    pub last_hydrate_ms: u64,
    /// Successful Valkey SET mirrors.
    pub valkey_mirrors: u64,
    /// Failed Valkey SET mirrors.
    pub valkey_mirror_errors: u64,
    /// Refresh inventory lists served from the replica.
    pub inventory_lists_local: u64,
    /// Refresh inventory lists served from Valkey.
    pub inventory_lists_valkey: u64,
    /// Refresh inventory lists that scanned Postgres.
    pub inventory_lists_postgres: u64,
    /// Serialized copy-on-write replica publications.
    pub applies: u64,
    /// LRU evictions.
    pub evictions: u64,
    /// Why the last eviction ran.
    pub last_eviction_reason: Option<String>,
    /// What the last eviction dropped.
    pub last_evicted_kind: Option<String>,
    /// When the last eviction ran, Unix ms.
    pub last_eviction_at_ms: i64,
    /// Last lazy-fill terminal layer (`valkey` / `postgres`).
    pub last_fill_layer: Option<String>,
    /// When the last lazy fill ran, Unix ms.
    pub last_fill_at_ms: i64,
}

/// Approximate heap allocation split for the immutable replica. The sum is
/// intentionally an estimate, but every category uses the same allocation
/// model as the LRU budget decision.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct DispatchMemoryBreakdown {
    /// Fixed `DispatchReplica` value size.
    pub base_bytes: u64,
    /// Kiro and Codex auth token maps.
    pub token_bytes: u64,
    /// Key routing records.
    pub key_bytes: u64,
    /// Bearer-hash to key-id index.
    pub key_hash_index_bytes: u64,
    /// Kiro routing account records.
    pub kiro_account_bytes: u64,
    /// Codex routing account records.
    pub codex_account_bytes: u64,
    /// Account group records.
    pub group_bytes: u64,
    /// Direct Anthropic channel records.
    pub anthropic_channel_bytes: u64,
    /// Mutation tombstones retained against stale fills.
    pub tombstone_bytes: u64,
    /// Runtime configuration and dynamic policy values.
    pub runtime_bytes: u64,
    /// Codex rate-limit status snapshot.
    pub codex_rate_limit_bytes: u64,
}

impl DispatchMemoryBreakdown {
    pub(crate) fn total_bytes(self) -> u64 {
        self.base_bytes
            .saturating_add(self.token_bytes)
            .saturating_add(self.key_bytes)
            .saturating_add(self.key_hash_index_bytes)
            .saturating_add(self.kiro_account_bytes)
            .saturating_add(self.codex_account_bytes)
            .saturating_add(self.group_bytes)
            .saturating_add(self.anthropic_channel_bytes)
            .saturating_add(self.tombstone_bytes)
            .saturating_add(self.runtime_bytes)
            .saturating_add(self.codex_rate_limit_bytes)
    }
}

/// Aggregate request-path measurements for one dispatch storage layer.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct DispatchLayerStats {
    /// Storage layer name.
    pub layer: &'static str,
    /// Number of requests that visited this layer.
    pub visits: u64,
    /// Visits that returned usable data.
    pub hits: u64,
    /// Visits that continued to the next layer.
    pub misses: u64,
    /// Requests whose deepest successful visit was this layer.
    pub terminal_hits: u64,
    /// Cumulative time spent in this layer.
    pub total_us: u64,
    /// Average time per visit.
    pub avg_us: u64,
    /// Slowest visit.
    pub max_us: u64,
    /// Most recent visit.
    pub last_us: u64,
}

pub(super) struct LayerCounters {
    layer: &'static str,
    visits: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    terminal_hits: AtomicU64,
    total_us: AtomicU64,
    max_us: AtomicU64,
    last_us: AtomicU64,
}

impl LayerCounters {
    pub(super) fn new(layer: &'static str) -> Self {
        Self {
            layer,
            visits: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            terminal_hits: AtomicU64::new(0),
            total_us: AtomicU64::new(0),
            max_us: AtomicU64::new(0),
            last_us: AtomicU64::new(0),
        }
    }

    pub(super) fn note(&self, sample: &DispatchLayerSample, terminal_layer: &str) {
        let us = sample.us.unwrap_or_else(|| sample.ms.max(0) as u64 * 1_000);
        self.visits.fetch_add(1, Ordering::Relaxed);
        if sample.hit {
            self.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
        }
        if sample.hit && sample.layer == terminal_layer {
            self.terminal_hits.fetch_add(1, Ordering::Relaxed);
        }
        self.total_us.fetch_add(us, Ordering::Relaxed);
        self.max_us.fetch_max(us, Ordering::Relaxed);
        self.last_us.store(us, Ordering::Relaxed);
    }

    pub(super) fn sample(&self) -> DispatchLayerStats {
        let visits = self.visits.load(Ordering::Relaxed);
        let total_us = self.total_us.load(Ordering::Relaxed);
        DispatchLayerStats {
            layer: self.layer,
            visits,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            terminal_hits: self.terminal_hits.load(Ordering::Relaxed),
            total_us,
            avg_us: total_us.checked_div(visits).unwrap_or(0),
            max_us: self.max_us.load(Ordering::Relaxed),
            last_us: self.last_us.load(Ordering::Relaxed),
        }
    }
}

/// One background actor job sample. No payloads.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct DispatchJobSample {
    /// `hydrate`, `token_reconcile`, `token_full_scan`, or `valkey_mirror`.
    pub name: &'static str,
    /// Successful runs.
    pub ok: u64,
    /// Failed runs.
    pub errors: u64,
    /// Last success, Unix ms.
    pub last_ok_at_ms: i64,
    /// Last failure, Unix ms.
    pub last_error_at_ms: i64,
    /// Duration of the last run.
    pub last_ms: u64,
    /// Last error summary, bounded for operator output.
    pub last_error: Option<String>,
}

/// LRU working-set description for the operator UI. Routing metadata is
/// pinned because request-path token misses have a safe point-refill path,
/// while missing routing views do not.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct DispatchAlgorithmSnapshot {
    /// Algorithm name.
    pub name: &'static str,
    /// Entries the LRU will not drop.
    pub pinned: &'static str,
    /// Entry kinds the LRU may drop, coldest first among equals.
    pub evicts: &'static [&'static str],
    /// Why the last eviction ran.
    pub last_eviction_reason: Option<String>,
    /// What the last eviction dropped.
    pub last_evicted_kind: Option<String>,
    /// When the last eviction ran, Unix ms.
    pub last_eviction_at_ms: i64,
}

/// Per-request miss stack recorded on lazy fill and consumed by the next
/// resolve.
#[derive(Debug, Clone)]
pub struct DispatchFillTrace {
    /// Ordered hops including the local miss that triggered the fill.
    pub layers: Vec<DispatchLayerSample>,
    /// Last hop that produced usable rows.
    pub terminal_layer: String,
}

/// Auth + routing fields applied together from `save_*_auth_update`.
#[derive(Clone, PartialEq, Eq)]
pub struct TokenApply {
    /// `kiro` or `codex`.
    pub provider: &'static str,
    /// Account name.
    pub account_name: String,
    /// Auth JSON.
    pub auth_json: String,
    /// Postgres `updated_at_ms`.
    pub updated_at_ms: i64,
    /// Account status.
    pub status: String,
    /// Last error.
    pub last_error: Option<String>,
    /// Last refresh timestamp.
    pub last_refresh_at_ms: Option<i64>,
    /// Kiro profile ARN.
    pub profile_arn: Option<String>,
    /// Kiro user id.
    pub user_id: Option<String>,
    /// Codex account id.
    pub account_id: Option<String>,
}
pub(super) struct JobCounters {
    ok: AtomicU64,
    errors: AtomicU64,
    last_ok_at_ms: AtomicI64,
    last_error_at_ms: AtomicI64,
    last_ms: AtomicU64,
    last_error: ArcSwap<Option<String>>,
}

impl JobCounters {
    pub(super) fn new() -> Self {
        Self {
            ok: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            last_ok_at_ms: AtomicI64::new(0),
            last_error_at_ms: AtomicI64::new(0),
            last_ms: AtomicU64::new(0),
            last_error: ArcSwap::from_pointee(None),
        }
    }

    pub(super) fn note_ok(&self, ms: u64) {
        self.ok.fetch_add(1, Ordering::Relaxed);
        self.last_ms.store(ms, Ordering::Relaxed);
        self.last_ok_at_ms.store(unix_ms(), Ordering::Relaxed);
        self.last_error.store(Arc::new(None));
    }

    pub(super) fn note_err(&self, ms: u64, error: String) {
        self.errors.fetch_add(1, Ordering::Relaxed);
        self.last_ms.store(ms, Ordering::Relaxed);
        self.last_error_at_ms.store(unix_ms(), Ordering::Relaxed);
        self.last_error.store(Arc::new(Some(error)));
    }

    pub(super) fn sample(&self, name: &'static str) -> DispatchJobSample {
        DispatchJobSample {
            name,
            ok: self.ok.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
            last_ok_at_ms: self.last_ok_at_ms.load(Ordering::Relaxed),
            last_error_at_ms: self.last_error_at_ms.load(Ordering::Relaxed),
            last_ms: self.last_ms.load(Ordering::Relaxed),
            last_error: (**self.last_error.load()).clone(),
        }
    }
}
