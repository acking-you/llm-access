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
    time::Duration,
};

use arc_swap::{ArcSwap, ArcSwapOption};
use hashbrown::HashMap;
use llm_access_core::store::DispatchLayerSample;
use lru::LruCache;
use parking_lot::Mutex;

mod actor;
mod apply;
mod backend;
mod read;
mod replica;

pub(crate) use apply::stamp_key_runtime_policy;
pub use backend::{AccountAuthRow, DispatchSource, PanicSource};
pub use replica::{
    expand_selected_account_names, AnthropicChannelEntry, CodexRoutingEntry, DispatchReplica,
    GroupEntry, KeyDispatchEntry, KeyRoutePolicy, KiroRoutingEntry, TokenEntry, TokenPlane,
    Tombstone, TombstoneKey,
};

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
    /// Last hydrate error summary, bounded for operator output.
    pub last_hydrate_error: Option<String>,
    /// Rough RSS contribution estimate.
    pub estimated_bytes: u64,
    /// Live budget.
    pub max_bytes: u64,
    /// Bearer lookups served from memory.
    pub auth_hits: u64,
    /// Bearer lookups that missed memory.
    pub auth_misses: u64,
    /// Candidate resolves served from memory.
    pub resolve_hits: u64,
    /// Candidate resolves that missed selected views.
    pub resolve_misses: u64,
    /// Lazy fills completed from Valkey.
    pub valkey_fills: u64,
    /// Lazy fills completed from Postgres.
    pub postgres_fills: u64,
    /// Cumulative Valkey fill time.
    pub valkey_fill_ms: u64,
    /// Cumulative Postgres fill time.
    pub postgres_fill_ms: u64,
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

// The repository can be rebuilt in the same process (notably in tests and
// embedded workers). A replaceable handle avoids pinning the first runtime
// forever, while readers still get an owned Arc without taking a lock.
static LIVE: LazyLock<ArcSwapOption<LocalDispatchCache>> = LazyLock::new(ArcSwapOption::empty);

struct TokenAccessTracker {
    recency: LruCache<String, ()>,
}

impl Default for TokenAccessTracker {
    fn default() -> Self {
        Self {
            // The byte budget, not an entry count, is authoritative. This
            // index is therefore unbounded and entries are removed alongside
            // token eviction/deletion.
            recency: LruCache::unbounded(),
        }
    }
}

impl TokenAccessTracker {
    fn key(provider: &str, account_name: &str) -> String {
        format!("{provider}:{account_name}")
    }

    fn touch(&mut self, provider: &str, account_names: &[String]) {
        for account_name in account_names {
            self.recency.put(Self::key(provider, account_name), ());
        }
    }

    fn contains(&self, provider: &str, account_name: &str) -> bool {
        self.recency.contains(&Self::key(provider, account_name))
    }

    fn remove(&mut self, provider: &str, account_name: &str) {
        self.recency.pop(&Self::key(provider, account_name));
    }

    fn pop_lru(&mut self) -> Option<String> {
        self.recency.pop_lru().map(|(key, ())| key)
    }

    fn prune_stale(&mut self, tokens: &TokenPlane) {
        let mut previous = std::mem::replace(&mut self.recency, LruCache::unbounded());
        while let Some((key, ())) = previous.pop_lru() {
            let present = key.split_once(':').is_some_and(|(provider, account_name)| {
                if provider == "kiro" {
                    tokens.kiro_auth.contains_key(account_name)
                } else if provider == "codex" {
                    tokens.codex_auth.contains_key(account_name)
                } else {
                    false
                }
            });
            if present {
                // Reinsert oldest to newest so the original ordering survives.
                self.recency.put(key, ());
            }
        }
    }
}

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
    auth_hits: AtomicU64,
    auth_misses: AtomicU64,
    resolve_hits: AtomicU64,
    resolve_misses: AtomicU64,
    valkey_fills: AtomicU64,
    postgres_fills: AtomicU64,
    valkey_fill_ms: AtomicU64,
    postgres_fill_ms: AtomicU64,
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
            auth_hits: AtomicU64::new(0),
            auth_misses: AtomicU64::new(0),
            resolve_hits: AtomicU64::new(0),
            resolve_misses: AtomicU64::new(0),
            valkey_fills: AtomicU64::new(0),
            postgres_fills: AtomicU64::new(0),
            valkey_fill_ms: AtomicU64::new(0),
            postgres_fill_ms: AtomicU64::new(0),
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

    pub(crate) fn note_auth_hit(&self) {
        self.auth_hits.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn note_auth_miss(&self) {
        self.auth_misses.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn note_resolve_hit(&self) {
        self.resolve_hits.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn note_resolve_miss(&self) {
        self.resolve_misses.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn note_valkey_fill(&self, ms: u64) {
        self.valkey_fills.fetch_add(1, Ordering::Relaxed);
        self.valkey_fill_ms.fetch_add(ms, Ordering::Relaxed);
    }

    pub(crate) fn note_postgres_fill(&self, ms: u64) {
        self.postgres_fills.fetch_add(1, Ordering::Relaxed);
        self.postgres_fill_ms.fetch_add(ms, Ordering::Relaxed);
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
            last_hydrate_error: (**self.last_hydrate_error.load()).clone(),
            estimated_bytes: estimate_bytes(&replica),
            max_bytes: self.max_bytes.load(Ordering::Acquire),
            auth_hits: self.auth_hits.load(Ordering::Relaxed),
            auth_misses: self.auth_misses.load(Ordering::Relaxed),
            resolve_hits: self.resolve_hits.load(Ordering::Relaxed),
            resolve_misses: self.resolve_misses.load(Ordering::Relaxed),
            valkey_fills: self.valkey_fills.load(Ordering::Relaxed),
            postgres_fills: self.postgres_fills.load(Ordering::Relaxed),
            valkey_fill_ms: self.valkey_fill_ms.load(Ordering::Relaxed),
            postgres_fill_ms: self.postgres_fill_ms.load(Ordering::Relaxed),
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

    fn evict_until_under_cap(&self, reason: &str) {
        let _write = self.write_lock.lock();
        let current = self.replica.load_full();
        let mut next = (*current).clone();
        let evicted = self.evict_replica_to_cap(&mut next);
        if !evicted.is_empty() {
            self.replica.store(Arc::new(next));
        }
        self.note_evictions(evicted, reason);
    }

    fn evict_replica_to_cap(&self, replica: &mut DispatchReplica) -> Vec<&'static str> {
        let mut access = self.token_access.lock();
        // Full hydrates and scans can remove tokens without going through a
        // point delete. Keep the auxiliary LRU bounded to live token names.
        access.prune_stale(&replica.tokens);
        let cap = self.max_bytes.load(Ordering::Acquire);
        let estimated = estimate_bytes(replica);
        if estimated <= cap {
            return Vec::new();
        }
        let evicted = evict_cold_tokens(replica, &mut access, estimated - cap);
        if !evicted.is_empty() {
            replica.tokens.token_epoch = replica.tokens.token_epoch.saturating_add(1);
        }
        evicted
    }

    fn note_evictions(&self, evicted: Vec<&'static str>, reason: &str) {
        let Some(last_kind) = evicted.last() else {
            return;
        };
        self.evictions
            .fetch_add(evicted.len() as u64, Ordering::Relaxed);
        self.last_eviction_reason
            .store(Arc::new(Some(reason.to_string())));
        self.last_evicted_kind
            .store(Arc::new(Some((*last_kind).to_string())));
        self.last_eviction_at_ms.store(unix_ms(), Ordering::Relaxed);
    }

    pub(crate) fn touch_tokens(&self, provider: &str, account_names: &[String]) {
        if account_names.is_empty() {
            return;
        }
        self.token_access.lock().touch(provider, account_names);
    }

    pub(crate) fn forget_token(&self, provider: &str, account_name: &str) {
        self.token_access.lock().remove(provider, account_name);
    }
}

#[derive(Clone, Copy)]
enum TokenKind {
    Kiro,
    Codex,
}

fn evict_cold_tokens(
    replica: &mut DispatchReplica,
    access: &mut TokenAccessTracker,
    bytes_to_reclaim: u64,
) -> Vec<&'static str> {
    // Never-touched tokens are colder than every tracked token. Remove those
    // first, then consume the existing `lru` crate's exact recency order.
    let mut never_touched = Vec::new();
    for (name, entry) in &replica.tokens.kiro_auth {
        if !access.contains("kiro", name) {
            never_touched.push((TokenKind::Kiro, name.clone(), token_estimated_bytes(name, entry)));
        }
    }
    for (name, entry) in &replica.tokens.codex_auth {
        if !access.contains("codex", name) {
            never_touched.push((
                TokenKind::Codex,
                name.clone(),
                token_estimated_bytes(name, entry),
            ));
        }
    }
    let mut reclaimed = 0u64;
    let mut evicted = Vec::new();
    for (kind, name, bytes) in never_touched {
        if reclaimed >= bytes_to_reclaim {
            break;
        }
        let (provider, label) = remove_token(replica, kind, &name);
        access.remove(provider, &name);
        reclaimed = reclaimed.saturating_add(bytes);
        evicted.push(label);
    }
    while reclaimed < bytes_to_reclaim {
        let Some(key) = access.pop_lru() else {
            break;
        };
        let Some((provider, name)) = key.split_once(':') else {
            continue;
        };
        let (kind, bytes) = match provider {
            "kiro" => replica
                .tokens
                .kiro_auth
                .get(name)
                .map(|entry| (TokenKind::Kiro, token_estimated_bytes(name, entry))),
            "codex" => replica
                .tokens
                .codex_auth
                .get(name)
                .map(|entry| (TokenKind::Codex, token_estimated_bytes(name, entry))),
            _ => None,
        }
        .unwrap_or((TokenKind::Kiro, 0));
        if bytes == 0 {
            continue;
        }
        let (_, label) = remove_token(replica, kind, name);
        reclaimed = reclaimed.saturating_add(bytes);
        evicted.push(label);
    }
    evicted
}

fn remove_token(
    replica: &mut DispatchReplica,
    kind: TokenKind,
    name: &str,
) -> (&'static str, &'static str) {
    match kind {
        TokenKind::Kiro => {
            replica.tokens.kiro_auth.remove(name);
            ("kiro", "kiro_token")
        },
        TokenKind::Codex => {
            replica.tokens.codex_auth.remove(name);
            ("codex", "codex_token")
        },
    }
}

pub(crate) fn unix_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

fn estimate_bytes(replica: &DispatchReplica) -> u64 {
    // This is an allocation estimate, not serialized payload length. Count
    // container slots plus owned heap capacities so a large policy JSON or
    // status error cannot hide behind a fixed per-row constant.
    let token_bytes = replica
        .tokens
        .kiro_auth
        .iter()
        .chain(replica.tokens.codex_auth.iter())
        .map(|(name, entry)| {
            std::mem::size_of::<(String, TokenEntry)>() + name.capacity() + entry.auth_json.len()
        })
        .sum::<usize>();
    let key_bytes = replica
        .routing
        .keys_by_id
        .iter()
        .map(|(map_key, key)| {
            std::mem::size_of::<(String, KeyDispatchEntry)>()
                + map_key.capacity()
                + key_dynamic_bytes(key)
        })
        .sum::<usize>();
    let hash_index_bytes = replica
        .routing
        .keys_by_hash
        .iter()
        .map(|(hash, key_id)| {
            std::mem::size_of::<(String, String)>() + hash.capacity() + key_id.capacity()
        })
        .sum::<usize>();
    let kiro_bytes = replica
        .routing
        .kiro_accounts
        .iter()
        .map(|(map_key, account)| {
            std::mem::size_of::<(String, KiroRoutingEntry)>()
                + map_key.capacity()
                + account.account_name.capacity()
                + option_string_bytes(&account.profile_arn)
                + option_string_bytes(&account.user_id)
                + account.status.capacity()
                + option_string_bytes(&account.last_error)
                + account.pool_strategy.capacity()
                + account.api_region.capacity()
                + proxy_dynamic_bytes(account.proxy.as_ref())
                + account.routing_identity.capacity()
                + account.cached_balance.as_ref().map_or(0, |balance| {
                    option_string_bytes(&balance.subscription_title)
                        + option_string_bytes(&balance.user_id)
                })
                + account.cached_cache.as_ref().map_or(0, |cache| {
                    cache.status.capacity() + option_string_bytes(&cache.error_message)
                })
        })
        .sum::<usize>();
    let codex_bytes = replica
        .routing
        .codex_accounts
        .iter()
        .map(|(map_key, account)| {
            std::mem::size_of::<(String, CodexRoutingEntry)>()
                + map_key.capacity()
                + account.account_name.capacity()
                + account.installation_id.capacity()
                + option_string_bytes(&account.account_id)
                + account.status.capacity()
                + option_string_bytes(&account.route_weight_tier)
                + option_string_bytes(&account.last_error)
                + proxy_dynamic_bytes(account.proxy.as_ref())
        })
        .sum::<usize>();
    let group_bytes = replica
        .routing
        .groups_by_id
        .iter()
        .map(|(group_id, group)| {
            std::mem::size_of::<(String, GroupEntry)>()
                + group_id.capacity()
                + group
                    .account_names
                    .capacity()
                    .saturating_mul(std::mem::size_of::<String>())
                + group
                    .account_names
                    .iter()
                    .map(String::capacity)
                    .sum::<usize>()
        })
        .sum::<usize>();
    let channel_bytes = replica
        .routing
        .anthropic_channels
        .iter()
        .map(|(map_key, channel)| {
            std::mem::size_of::<(String, AnthropicChannelEntry)>()
                + map_key.capacity()
                + channel.channel_name.capacity()
                + channel.status.capacity()
                + channel.base_url.capacity()
                + option_string_bytes(&channel.api_key)
                + channel
                    .cache_hit_rate_limits
                    .capacity()
                    .saturating_mul(std::mem::size_of::<
                        llm_access_core::store::AnthropicCacheHitRateLimit,
                    >())
                + proxy_dynamic_bytes(channel.proxy.as_ref())
        })
        .sum::<usize>();
    let tombstone_bytes = replica
        .routing
        .tombstones
        .keys()
        .map(|key| std::mem::size_of::<(TombstoneKey, Tombstone)>() + tombstone_dynamic_bytes(key))
        .sum::<usize>();

    std::mem::size_of::<DispatchReplica>()
        .saturating_add(token_bytes)
        .saturating_add(key_bytes)
        .saturating_add(hash_index_bytes)
        .saturating_add(kiro_bytes)
        .saturating_add(codex_bytes)
        .saturating_add(group_bytes)
        .saturating_add(channel_bytes)
        .saturating_add(tombstone_bytes)
        .saturating_add(runtime_dynamic_bytes(&replica.routing.runtime))
        .saturating_add(codex_status_dynamic_bytes(replica.routing.codex_rate_limit.as_ref()))
        as u64
}

fn key_dynamic_bytes(key: &KeyDispatchEntry) -> usize {
    key.key_id.capacity()
        + key.key_hash.capacity()
        + key.key_name.capacity()
        + key.provider_type.capacity()
        + key.protocol_family.capacity()
        + key.status.capacity()
        + key.route_strategy.capacity()
        + option_string_bytes(&key.account_group_id)
        + key
            .selected_account_names
            .capacity()
            .saturating_mul(std::mem::size_of::<String>())
        + key
            .selected_account_names
            .iter()
            .map(String::capacity)
            .sum::<usize>()
        + policy_dynamic_bytes(&key.policy)
}

fn policy_dynamic_bytes(policy: &KeyRoutePolicy) -> usize {
    let preferred_accounts = policy
        .model_group_preferred_account_names
        .iter()
        .map(|(model, accounts)| {
            64 + model.capacity()
                + accounts
                    .capacity()
                    .saturating_mul(std::mem::size_of::<String>())
                + accounts.iter().map(String::capacity).sum::<usize>()
        })
        .sum::<usize>();
    let channel_preferences = policy
        .model_channel_preferences
        .iter()
        .map(|(model, channel)| 64 + model.capacity() + channel.capacity())
        .sum::<usize>();
    let preference_group_ids = policy
        .model_group_preference_group_ids
        .iter()
        .map(|(model, group_id)| 64 + model.capacity() + group_id.capacity())
        .sum::<usize>();
    policy.policy_fallback_model.capacity()
        + policy.model_name_map_json.capacity()
        + preferred_accounts
        + preference_group_ids
        + policy.cache_kmodels_json.capacity()
        + policy.cache_policy_json.capacity()
        + option_string_bytes(&policy.cache_policy_override_json)
        + policy.prefix_cache_mode.capacity()
        + policy.billable_model_multipliers_json.capacity()
        + option_string_bytes(&policy.billable_model_multipliers_override_json)
        + policy.preferred_pool_strategy.capacity()
        + policy.anthropic_upstream_pool_mode.capacity()
        + channel_preferences
}

fn runtime_dynamic_bytes(runtime: &crate::records::RuntimeConfigRecord) -> usize {
    runtime.id.capacity()
        + runtime.codex_client_version.capacity()
        + runtime.usage_query_bind_addr.capacity()
        + runtime.usage_query_base_url.capacity()
        + runtime.kiro_cache_kmodels_json.capacity()
        + runtime.kiro_billable_model_multipliers_json.capacity()
        + runtime.kiro_cache_policy_json.capacity()
        + runtime.kiro_prefix_cache_mode.capacity()
        + option_string_bytes(&runtime.kiro_thinking_guard_codex_key_id)
        + runtime.kiro_thinking_guard_keywords_json.capacity()
        + runtime.kiro_thinking_guard_identity_response_zh.capacity()
        + runtime.kiro_thinking_guard_identity_response_en.capacity()
        + runtime.kiro_thinking_guard_refusal_response_zh.capacity()
        + runtime.kiro_thinking_guard_refusal_response_en.capacity()
}

fn proxy_dynamic_bytes(proxy: Option<&llm_access_core::store::ProviderProxyConfig>) -> usize {
    proxy.map_or(0, |proxy| {
        proxy.proxy_url.capacity()
            + option_string_bytes(&proxy.proxy_username)
            + option_string_bytes(&proxy.proxy_password)
    })
}

fn codex_status_dynamic_bytes(
    status: Option<&llm_access_core::store::CodexRateLimitStatus>,
) -> usize {
    status.map_or(0, |status| {
        status.status.capacity()
            + status.source_url.capacity()
            + option_string_bytes(&status.error_message)
            + status
                .accounts
                .capacity()
                .saturating_mul(
                    std::mem::size_of::<llm_access_core::store::CodexPublicAccountStatus>(),
                )
            + status
                .accounts
                .iter()
                .map(|account| {
                    account.name.capacity()
                        + account.status.capacity()
                        + option_string_bytes(&account.plan_type)
                        + option_string_bytes(&account.usage_error_message)
                })
                .sum::<usize>()
            + status
                .buckets
                .capacity()
                .saturating_mul(std::mem::size_of::<llm_access_core::store::CodexRateLimitBucket>())
            + status
                .buckets
                .iter()
                .map(|bucket| {
                    bucket.limit_id.capacity()
                        + option_string_bytes(&bucket.limit_name)
                        + bucket.display_name.capacity()
                        + option_string_bytes(&bucket.plan_type)
                        + option_string_bytes(&bucket.account_name)
                        + bucket
                            .credits
                            .as_ref()
                            .map_or(0, |credits| option_string_bytes(&credits.balance))
                })
                .sum::<usize>()
    })
}

fn tombstone_dynamic_bytes(key: &TombstoneKey) -> usize {
    match key {
        TombstoneKey::KeyId(value)
        | TombstoneKey::KeyHash(value)
        | TombstoneKey::KiroAccount(value)
        | TombstoneKey::CodexAccount(value)
        | TombstoneKey::Group(value)
        | TombstoneKey::Channel(value)
        | TombstoneKey::KiroAuth(value)
        | TombstoneKey::CodexAuth(value) => value.capacity(),
    }
}

fn option_string_bytes(value: &Option<String>) -> usize {
    value.as_ref().map_or(0, String::capacity)
}

fn token_estimated_bytes(name: &str, entry: &TokenEntry) -> u64 {
    std::mem::size_of::<(String, TokenEntry)>()
        .saturating_add(name.len())
        .saturating_add(entry.auth_json.len()) as u64
}

struct JobCounters {
    ok: AtomicU64,
    errors: AtomicU64,
    last_ok_at_ms: AtomicI64,
    last_error_at_ms: AtomicI64,
    last_ms: AtomicU64,
    last_error: ArcSwap<Option<String>>,
}

impl JobCounters {
    fn new() -> Self {
        Self {
            ok: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            last_ok_at_ms: AtomicI64::new(0),
            last_error_at_ms: AtomicI64::new(0),
            last_ms: AtomicU64::new(0),
            last_error: ArcSwap::from_pointee(None),
        }
    }

    fn note_ok(&self, ms: u64) {
        self.ok.fetch_add(1, Ordering::Relaxed);
        self.last_ms.store(ms, Ordering::Relaxed);
        self.last_ok_at_ms.store(unix_ms(), Ordering::Relaxed);
        self.last_error.store(Arc::new(None));
    }

    fn note_err(&self, ms: u64, error: String) {
        self.errors.fetch_add(1, Ordering::Relaxed);
        self.last_ms.store(ms, Ordering::Relaxed);
        self.last_error_at_ms.store(unix_ms(), Ordering::Relaxed);
        self.last_error.store(Arc::new(Some(error)));
    }

    fn sample(&self, name: &'static str) -> DispatchJobSample {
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

#[cfg(test)]
mod tests;
