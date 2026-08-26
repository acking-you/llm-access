//! Always-on in-process dispatch replica for the API request path.
//!
//! Reads never wait on the background actor. Misses lazy-fill from Valkey then
//! a Postgres key slice. The actor hydrates authoritative routing state from
//! Postgres and uses Valkey only for generations, token-dirty signals, and
//! request-cache seeding.
//! Operator stats feed `/readyz`, `GET /admin/llm-gateway/dispatch-cache`,
//! Monitor, Overview, and Usage `layers` / `terminal_layer`.

use std::{
    collections::VecDeque,
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
        Arc, LazyLock,
    },
};

use arc_swap::{ArcSwap, ArcSwapOption};
use hashbrown::HashMap;
use lru::LruCache;
use parking_lot::Mutex;

mod actor;
mod apply;
mod backend;
mod memory;
mod read;
mod replica;
mod telemetry;

pub(crate) use apply::stamp_key_runtime_policy;
pub use backend::{AccountAuthRow, DispatchSource};
use memory::{estimate_memory, TokenAccessTracker};
pub use replica::{
    AnthropicChannelEntry, CodexRoutingEntry, DispatchReplica, GroupEntry, KeyDispatchEntry,
    KeyRoutePolicy, KiroRoutingEntry, TokenEntry, TokenPlane,
};
use replica::{Tombstone, TombstoneKey};
pub use telemetry::{
    DispatchAlgorithmSnapshot, DispatchCacheConfig, DispatchCacheStats, DispatchFillTrace,
    DispatchJobSample, DispatchLayerStats, DispatchMemoryBreakdown, TokenApply,
};
use telemetry::{JobCounters, LayerCounters};

// The repository can be rebuilt in the same process (notably in tests and
// embedded workers). A replaceable handle avoids pinning the first runtime
// forever, while readers still get an owned Arc without taking a lock.
static LIVE: LazyLock<ArcSwapOption<LocalDispatchCache>> = LazyLock::new(ArcSwapOption::empty);

const MAX_PENDING_FILL_KEYS: usize = 4096;
const MAX_PENDING_FILLS_PER_KEY: usize = 64;

/// Process-local dispatch replica.
pub struct LocalDispatchCache {
    replica: ArcSwap<DispatchReplica>,
    /// Serializes copy-on-write publication. ArcSwap makes reads lock-free,
    /// but writers still need one commit point or concurrent clones can lose
    /// each other's updates.
    write_lock: Mutex<()>,
    /// Hot-path recency lives outside the immutable replica. A route read
    /// therefore does not clone every key, account, and token merely to move
    /// one LRU entry.
    token_access: Mutex<TokenAccessTracker>,
    ready: AtomicBool,
    hydrated: AtomicBool,
    apply_seq: AtomicU64,
    max_bytes: AtomicU64,
    last_hydrate_error: ArcSwap<Option<String>>,
    last_eviction_reason: ArcSwap<Option<String>>,
    last_evicted_kind: ArcSwap<Option<String>>,
    last_eviction_at_ms: AtomicI64,
    source: std::sync::OnceLock<Arc<dyn DispatchSource>>,
    actor_started: AtomicBool,
    hydrate_notify: tokio::sync::Notify,
    needs_hydrate: AtomicBool,
    last_token_seen_ms: AtomicI64,
    last_hydrate_ms: AtomicU64,
    peak_estimated_bytes: AtomicU64,
    auth_hits: AtomicU64,
    auth_misses: AtomicU64,
    auth_lookup_total_us: AtomicU64,
    auth_lookup_max_us: AtomicU64,
    auth_lookup_last_us: AtomicU64,
    resolve_hits: AtomicU64,
    resolve_misses: AtomicU64,
    resolve_samples: AtomicU64,
    resolve_total_us: AtomicU64,
    resolve_max_us: AtomicU64,
    resolve_last_us: AtomicU64,
    local_layer: LayerCounters,
    valkey_layer: LayerCounters,
    postgres_layer: LayerCounters,
    valkey_fills: AtomicU64,
    postgres_fills: AtomicU64,
    valkey_fill_ms: AtomicU64,
    postgres_fill_ms: AtomicU64,
    valkey_fill_us: AtomicU64,
    valkey_fill_max_us: AtomicU64,
    valkey_fill_last_us: AtomicU64,
    postgres_fill_us: AtomicU64,
    postgres_fill_max_us: AtomicU64,
    postgres_fill_last_us: AtomicU64,
    hydrates: AtomicU64,
    hydrate_skips: AtomicU64,
    last_hydrate_source: ArcSwap<Option<String>>,
    last_kiro_generation: AtomicI64,
    last_codex_generation: AtomicI64,
    valkey_mirrors: AtomicU64,
    valkey_mirror_errors: AtomicU64,
    inventory_lists_local: AtomicU64,
    inventory_lists_valkey: AtomicU64,
    inventory_lists_postgres: AtomicU64,
    applies: AtomicU64,
    evictions: AtomicU64,
    last_fill_layer: ArcSwap<Option<String>>,
    last_fill_at_ms: AtomicI64,
    pending_fills: Mutex<LruCache<String, VecDeque<DispatchFillTrace>>>,
    job_hydrate: JobCounters,
    job_token_reconcile: JobCounters,
    job_token_full_scan: JobCounters,
    job_valkey_mirror: JobCounters,
}

impl LocalDispatchCache {
    /// Build a ready cache from an in-memory replica. Used by tests.
    pub fn from_ready_replica(replica: DispatchReplica) -> Arc<Self> {
        Arc::new(Self {
            replica: ArcSwap::from_pointee(replica),
            write_lock: Mutex::new(()),
            token_access: Mutex::new(TokenAccessTracker::default()),
            ready: AtomicBool::new(true),
            hydrated: AtomicBool::new(true),
            apply_seq: AtomicU64::new(1),
            max_bytes: AtomicU64::new(llm_access_core::store::DEFAULT_DISPATCH_CACHE_MAX_BYTES),
            last_hydrate_error: ArcSwap::from_pointee(None),
            last_eviction_reason: ArcSwap::from_pointee(None),
            last_evicted_kind: ArcSwap::from_pointee(None),
            last_eviction_at_ms: AtomicI64::new(0),
            source: std::sync::OnceLock::new(),
            actor_started: AtomicBool::new(false),
            hydrate_notify: tokio::sync::Notify::new(),
            needs_hydrate: AtomicBool::new(false),
            last_token_seen_ms: AtomicI64::new(0),
            last_hydrate_ms: AtomicU64::new(0),
            peak_estimated_bytes: AtomicU64::new(0),
            auth_hits: AtomicU64::new(0),
            auth_misses: AtomicU64::new(0),
            auth_lookup_total_us: AtomicU64::new(0),
            auth_lookup_max_us: AtomicU64::new(0),
            auth_lookup_last_us: AtomicU64::new(0),
            resolve_hits: AtomicU64::new(0),
            resolve_misses: AtomicU64::new(0),
            resolve_samples: AtomicU64::new(0),
            resolve_total_us: AtomicU64::new(0),
            resolve_max_us: AtomicU64::new(0),
            resolve_last_us: AtomicU64::new(0),
            local_layer: LayerCounters::new("local_memory"),
            valkey_layer: LayerCounters::new("valkey"),
            postgres_layer: LayerCounters::new("postgres"),
            valkey_fills: AtomicU64::new(0),
            postgres_fills: AtomicU64::new(0),
            valkey_fill_ms: AtomicU64::new(0),
            postgres_fill_ms: AtomicU64::new(0),
            valkey_fill_us: AtomicU64::new(0),
            valkey_fill_max_us: AtomicU64::new(0),
            valkey_fill_last_us: AtomicU64::new(0),
            postgres_fill_us: AtomicU64::new(0),
            postgres_fill_max_us: AtomicU64::new(0),
            postgres_fill_last_us: AtomicU64::new(0),
            hydrates: AtomicU64::new(0),
            hydrate_skips: AtomicU64::new(0),
            last_hydrate_source: ArcSwap::from_pointee(None),
            last_kiro_generation: AtomicI64::new(0),
            last_codex_generation: AtomicI64::new(0),
            valkey_mirrors: AtomicU64::new(0),
            valkey_mirror_errors: AtomicU64::new(0),
            inventory_lists_local: AtomicU64::new(0),
            inventory_lists_valkey: AtomicU64::new(0),
            inventory_lists_postgres: AtomicU64::new(0),
            applies: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            last_fill_layer: ArcSwap::from_pointee(None),
            last_fill_at_ms: AtomicI64::new(0),
            pending_fills: Mutex::new(LruCache::new(
                NonZeroUsize::new(MAX_PENDING_FILL_KEYS)
                    .expect("dispatch fill trace capacity is non-zero"),
            )),
            job_hydrate: JobCounters::new(),
            job_token_reconcile: JobCounters::new(),
            job_token_full_scan: JobCounters::new(),
            job_valkey_mirror: JobCounters::new(),
        })
    }

    /// Empty cache that is already serving (lazy fill on miss).
    pub fn empty() -> Arc<Self> {
        let mut replica = DispatchReplica::default();
        // RuntimeConfigRecord::default() is timestamped at construction for
        // normal persistence flows. An empty replica is different: it has not
        // observed any durable config, so its merge clock must start at zero
        // or an older persisted row would lose to this synthetic default.
        replica.routing.runtime.updated_at_ms = 0;
        let cache = Self::from_ready_replica(replica);
        cache.hydrated.store(false, Ordering::Release);
        cache
    }

    /// Process-wide replica when the API constructed one.
    pub fn live() -> Option<Arc<Self>> {
        LIVE.load_full()
    }

    /// Whether reads may proceed.
    pub fn ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    /// Whether a full hydrate has completed at least once.
    pub fn hydrated(&self) -> bool {
        self.hydrated.load(Ordering::Acquire)
    }

    /// Live working-set budget. Triggers LRU eviction when lowered.
    pub fn set_max_bytes(&self, max_bytes: u64) {
        let bounded = max_bytes.clamp(
            llm_access_core::store::MIN_DISPATCH_CACHE_MAX_BYTES,
            llm_access_core::store::MAX_DISPATCH_CACHE_MAX_BYTES,
        );
        let previous = self.max_bytes.swap(bounded, Ordering::AcqRel);
        if bounded < previous {
            self.evict_until_under_cap("cap_lowered");
        }
    }

    pub(crate) fn note_auth(&self, hit: bool, elapsed_us: u64) {
        if hit {
            self.auth_hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.auth_misses.fetch_add(1, Ordering::Relaxed);
        }
        self.auth_lookup_total_us
            .fetch_add(elapsed_us, Ordering::Relaxed);
        self.auth_lookup_max_us
            .fetch_max(elapsed_us, Ordering::Relaxed);
        self.auth_lookup_last_us
            .store(elapsed_us, Ordering::Relaxed);
    }

    pub(crate) fn note_resolve_hit(&self) {
        self.resolve_hits.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn note_resolve_miss(&self) {
        self.resolve_misses.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn note_resolve_trace(
        &self,
        layers: &[llm_access_core::store::DispatchLayerSample],
        terminal_layer: &str,
        total_us: u64,
    ) {
        self.resolve_samples.fetch_add(1, Ordering::Relaxed);
        self.resolve_total_us.fetch_add(total_us, Ordering::Relaxed);
        self.resolve_max_us.fetch_max(total_us, Ordering::Relaxed);
        self.resolve_last_us.store(total_us, Ordering::Relaxed);
        for layer in layers {
            match layer.layer.as_str() {
                "local_memory" => self.local_layer.note(layer, terminal_layer),
                "valkey" => self.valkey_layer.note(layer, terminal_layer),
                "postgres" => self.postgres_layer.note(layer, terminal_layer),
                _ => {},
            }
        }
    }

    pub(crate) fn note_valkey_fill(&self, us: u64) {
        self.valkey_fills.fetch_add(1, Ordering::Relaxed);
        self.valkey_fill_ms.fetch_add(us / 1_000, Ordering::Relaxed);
        self.valkey_fill_us.fetch_add(us, Ordering::Relaxed);
        self.valkey_fill_max_us.fetch_max(us, Ordering::Relaxed);
        self.valkey_fill_last_us.store(us, Ordering::Relaxed);
    }

    pub(crate) fn note_postgres_fill(&self, us: u64) {
        self.postgres_fills.fetch_add(1, Ordering::Relaxed);
        self.postgres_fill_ms
            .fetch_add(us / 1_000, Ordering::Relaxed);
        self.postgres_fill_us.fetch_add(us, Ordering::Relaxed);
        self.postgres_fill_max_us.fetch_max(us, Ordering::Relaxed);
        self.postgres_fill_last_us.store(us, Ordering::Relaxed);
    }

    pub(crate) fn note_inventory(&self, layer: &str) {
        match layer {
            "local" => {
                self.inventory_lists_local.fetch_add(1, Ordering::Relaxed);
            },
            "valkey" => {
                self.inventory_lists_valkey.fetch_add(1, Ordering::Relaxed);
            },
            _ => {
                self.inventory_lists_postgres
                    .fetch_add(1, Ordering::Relaxed);
            },
        }
    }

    pub(crate) fn note_mirror(&self, ok: bool) {
        if ok {
            self.valkey_mirrors.fetch_add(1, Ordering::Relaxed);
        } else {
            self.valkey_mirror_errors.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn note_hydrate_skip(&self) {
        self.hydrate_skips.fetch_add(1, Ordering::Relaxed);
        self.last_hydrate_source
            .store(Arc::new(Some("skipped".to_string())));
    }

    pub(crate) fn advance_last_token_seen_ms(&self, candidate: i64) {
        if candidate <= 0 {
            return;
        }
        self.last_token_seen_ms
            .fetch_max(candidate, Ordering::AcqRel);
    }

    #[cfg(test)]
    pub(crate) fn last_token_seen_ms(&self) -> i64 {
        self.last_token_seen_ms.load(Ordering::Acquire)
    }

    pub(crate) fn note_hydrate_source(&self, source: &str) {
        self.last_hydrate_source
            .store(Arc::new(Some(source.to_string())));
    }

    pub(crate) fn last_generations(&self) -> (i64, i64) {
        (
            self.last_kiro_generation.load(Ordering::Acquire),
            self.last_codex_generation.load(Ordering::Acquire),
        )
    }

    pub(crate) fn set_last_generations(&self, kiro: i64, codex: i64) {
        self.last_kiro_generation.store(kiro, Ordering::Release);
        self.last_codex_generation.store(codex, Ordering::Release);
    }

    pub(crate) fn should_skip_catchup(&self, generations: (i64, i64)) -> bool {
        self.hydrated() && self.last_generations() == generations
    }

    pub(crate) fn note_job_ok(&self, job: &str, ms: u64) {
        self.job_counters(job).note_ok(ms);
    }

    pub(crate) fn note_job_err(&self, job: &str, ms: u64, error: String) {
        self.job_counters(job).note_err(ms, error);
    }

    fn job_counters(&self, job: &str) -> &JobCounters {
        match job {
            "token_reconcile" => &self.job_token_reconcile,
            "token_full_scan" => &self.job_token_full_scan,
            "valkey_mirror" => &self.job_valkey_mirror,
            _ => &self.job_hydrate,
        }
    }

    pub(crate) fn record_fill_trace(&self, key_id: &str, trace: DispatchFillTrace) {
        self.last_fill_layer
            .store(Arc::new(Some(trace.terminal_layer.clone())));
        self.last_fill_at_ms.store(unix_ms(), Ordering::Relaxed);
        let mut pending = self.pending_fills.lock();
        if let Some(queue) = pending.get_mut(key_id) {
            if queue.len() == MAX_PENDING_FILLS_PER_KEY {
                queue.pop_front();
            }
            queue.push_back(trace);
        } else {
            pending.put(key_id.to_string(), VecDeque::from([trace]));
        }
    }

    pub(crate) fn take_fill_trace(&self, key_id: &str) -> Option<DispatchFillTrace> {
        let mut pending = self.pending_fills.lock();
        let trace = pending.get_mut(key_id).and_then(VecDeque::pop_front);
        if pending.peek(key_id).is_some_and(VecDeque::is_empty) {
            pending.pop(key_id);
        }
        trace
    }

    /// Background job samples for the admin snapshot.
    pub fn job_samples(&self) -> Vec<DispatchJobSample> {
        vec![
            self.job_hydrate.sample("hydrate"),
            self.job_token_reconcile.sample("token_reconcile"),
            self.job_token_full_scan.sample("token_full_scan"),
            self.job_valkey_mirror.sample("valkey_mirror"),
        ]
    }

    /// LRU description for the admin snapshot.
    pub fn algorithm_snapshot(&self) -> DispatchAlgorithmSnapshot {
        DispatchAlgorithmSnapshot {
            name: "lru_tokens",
            pinned: "routing_metadata",
            evicts: &["kiro_token", "codex_token"],
            last_eviction_reason: (**self.last_eviction_reason.load()).clone(),
            last_evicted_kind: (**self.last_evicted_kind.load()).clone(),
            last_eviction_at_ms: self.last_eviction_at_ms.load(Ordering::Relaxed),
        }
    }

    /// Reload one account's auth JSON from Postgres. Used before OAuth.
    pub async fn reload_account_auth(
        &self,
        provider: &str,
        account: &str,
    ) -> anyhow::Result<Option<AccountAuthRow>> {
        let Some(source) = self.source.get() else {
            return Ok(None);
        };
        source.load_account_auth(provider, account).await
    }

    /// Wake the background actor for a full hydrate. Admin apply failures use
    /// this as a safety net; it is not the request-path miss path.
    pub fn notify_hydrate(&self) {
        self.needs_hydrate.store(true, Ordering::Release);
        self.hydrate_notify.notify_one();
    }

    /// Expand selected account names using the live replica maps.
    pub fn expand_selected_account_names_for(
        &self,
        provider: &str,
        strategy: &str,
        group_id: Option<&str>,
        fixed_account_name: Option<&str>,
        auto_account_names: &[String],
    ) -> Vec<String> {
        let replica = self.replica.load();
        replica::expand_selected_account_names(
            &replica.routing,
            provider,
            strategy,
            group_id,
            fixed_account_name,
            auto_account_names,
        )
    }

    /// Runtime config plus groups used when converting a committed key bundle.
    pub fn runtime_and_groups(
        &self,
    ) -> (crate::records::RuntimeConfigRecord, HashMap<String, GroupEntry>) {
        let replica = self.replica.load();
        (replica.routing.runtime.clone(), replica.routing.groups_by_id.clone())
    }

    /// Snapshot operator stats.
    pub fn stats(&self) -> DispatchCacheStats {
        let replica = self.replica.load();
        let now_ms = unix_ms();
        let memory = estimate_memory(&replica);
        let estimated_bytes = memory.total_bytes();
        self.peak_estimated_bytes
            .fetch_max(estimated_bytes, Ordering::Relaxed);
        let auth_samples = self
            .auth_hits
            .load(Ordering::Relaxed)
            .saturating_add(self.auth_misses.load(Ordering::Relaxed));
        let auth_lookup_total_us = self.auth_lookup_total_us.load(Ordering::Relaxed);
        let resolve_samples = self.resolve_samples.load(Ordering::Relaxed);
        let resolve_total_us = self.resolve_total_us.load(Ordering::Relaxed);
        DispatchCacheStats {
            ready: self.ready(),
            hydrated: self.hydrated(),
            algorithm: "lru_tokens",
            pinned: "routing_metadata",
            routing_epoch: replica.routing.routing_epoch,
            token_epoch: replica.tokens.token_epoch,
            hydrated_at_ms: replica.routing.hydrated_at_ms,
            routing_lag_ms: now_ms.saturating_sub(replica.routing.hydrated_at_ms),
            kiro_accounts: replica.routing.kiro_accounts.len() as u64,
            codex_accounts: replica.routing.codex_accounts.len() as u64,
            tokens: (replica.tokens.kiro_auth.len() + replica.tokens.codex_auth.len()) as u64,
            keys: replica.routing.keys_by_id.len() as u64,
            kiro_routing_errors: replica
                .routing
                .kiro_accounts
                .values()
                .filter(|account| account.routing_error.is_some())
                .count() as u64,
            codex_routing_errors: replica
                .routing
                .codex_accounts
                .values()
                .filter(|account| account.routing_error.is_some())
                .count() as u64,
            anthropic_routing_errors: replica
                .routing
                .anthropic_channels
                .values()
                .filter(|channel| channel.routing_error.is_some())
                .count() as u64,
            last_hydrate_error: (**self.last_hydrate_error.load()).clone(),
            estimated_bytes,
            peak_estimated_bytes: self.peak_estimated_bytes.load(Ordering::Relaxed),
            max_bytes: self.max_bytes.load(Ordering::Acquire),
            memory,
            auth_hits: self.auth_hits.load(Ordering::Relaxed),
            auth_misses: self.auth_misses.load(Ordering::Relaxed),
            auth_lookup_total_us,
            auth_lookup_avg_us: auth_lookup_total_us.checked_div(auth_samples).unwrap_or(0),
            auth_lookup_max_us: self.auth_lookup_max_us.load(Ordering::Relaxed),
            auth_lookup_last_us: self.auth_lookup_last_us.load(Ordering::Relaxed),
            resolve_hits: self.resolve_hits.load(Ordering::Relaxed),
            resolve_misses: self.resolve_misses.load(Ordering::Relaxed),
            resolve_total_us,
            resolve_avg_us: resolve_total_us.checked_div(resolve_samples).unwrap_or(0),
            resolve_max_us: self.resolve_max_us.load(Ordering::Relaxed),
            resolve_last_us: self.resolve_last_us.load(Ordering::Relaxed),
            resolve_layers: vec![
                self.local_layer.sample(),
                self.valkey_layer.sample(),
                self.postgres_layer.sample(),
            ],
            valkey_fills: self.valkey_fills.load(Ordering::Relaxed),
            postgres_fills: self.postgres_fills.load(Ordering::Relaxed),
            valkey_fill_ms: self.valkey_fill_ms.load(Ordering::Relaxed),
            valkey_fill_us: self.valkey_fill_us.load(Ordering::Relaxed),
            valkey_fill_max_us: self.valkey_fill_max_us.load(Ordering::Relaxed),
            valkey_fill_last_us: self.valkey_fill_last_us.load(Ordering::Relaxed),
            postgres_fill_ms: self.postgres_fill_ms.load(Ordering::Relaxed),
            postgres_fill_us: self.postgres_fill_us.load(Ordering::Relaxed),
            postgres_fill_max_us: self.postgres_fill_max_us.load(Ordering::Relaxed),
            postgres_fill_last_us: self.postgres_fill_last_us.load(Ordering::Relaxed),
            hydrates: self.hydrates.load(Ordering::Relaxed),
            hydrate_skips: self.hydrate_skips.load(Ordering::Relaxed),
            last_hydrate_source: (**self.last_hydrate_source.load()).clone(),
            last_hydrate_ms: self.last_hydrate_ms.load(Ordering::Relaxed),
            valkey_mirrors: self.valkey_mirrors.load(Ordering::Relaxed),
            valkey_mirror_errors: self.valkey_mirror_errors.load(Ordering::Relaxed),
            inventory_lists_local: self.inventory_lists_local.load(Ordering::Relaxed),
            inventory_lists_valkey: self.inventory_lists_valkey.load(Ordering::Relaxed),
            inventory_lists_postgres: self.inventory_lists_postgres.load(Ordering::Relaxed),
            applies: self.applies.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            last_eviction_reason: (**self.last_eviction_reason.load()).clone(),
            last_evicted_kind: (**self.last_evicted_kind.load()).clone(),
            last_eviction_at_ms: self.last_eviction_at_ms.load(Ordering::Relaxed),
            last_fill_layer: (**self.last_fill_layer.load()).clone(),
            last_fill_at_ms: self.last_fill_at_ms.load(Ordering::Relaxed),
        }
    }

    fn next_seq(&self) -> u64 {
        self.apply_seq
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1)
    }

    pub(crate) fn apply_watermark(&self) -> u64 {
        // Sequence allocation and publication share `write_lock`. Taking the
        // same lock here gives hydrate a real publication boundary:
        //
        //   committed before watermark | hydrate I/O | preserve after watermark
        //
        // Without this lock, hydrate could observe a reserved sequence whose
        // replica publication had not completed yet and later discard it.
        let _write = self.write_lock.lock();
        self.apply_seq.load(Ordering::Acquire)
    }

    fn rcu_with_seq(&self, update: impl FnOnce(&mut DispatchReplica, u64)) {
        self.rcu(|replica| {
            let seq = self.next_seq();
            update(replica, seq);
        });
    }

    fn rcu(&self, update: impl FnOnce(&mut DispatchReplica)) {
        let _write = self.write_lock.lock();
        let current = self.replica.load_full();
        let mut next = (*current).clone();
        update(&mut next);
        let evicted = self.evict_replica_to_cap(&mut next);
        self.replica.store(Arc::new(next));
        self.applies.fetch_add(1, Ordering::Relaxed);
        self.note_evictions(evicted, "over_cap");
    }
}

pub(crate) fn unix_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests;
