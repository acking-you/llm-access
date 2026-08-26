//! In-process dispatch replica used on the API request path.

use std::{
    sync::{
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use arc_swap::ArcSwap;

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

/// Runtime knobs for the background hydrate actor.
#[derive(Debug, Clone)]
pub struct DispatchCacheConfig {
    /// How long `serve()` waits for the first hydrate.
    pub hydrate_timeout: Duration,
    /// Routing full-hydrate interval.
    pub routing_refresh: Duration,
    /// Incremental token reconcile interval.
    pub token_reconcile: Duration,
    /// Full token scan interval.
    pub token_full_scan: Duration,
    /// Whether the actor should mirror Valkey.
    pub valkey_mirror: bool,
}

impl Default for DispatchCacheConfig {
    fn default() -> Self {
        Self {
            hydrate_timeout: Duration::from_secs(10),
            routing_refresh: Duration::from_secs(45),
            token_reconcile: Duration::from_secs(5),
            token_full_scan: Duration::from_secs(5 * 60),
            valkey_mirror: true,
        }
    }
}

/// Operator-facing replica counters. No payloads.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct DispatchCacheStats {
    /// Replica is serving reads.
    pub ready: bool,
    /// At least one successful full hydrate completed.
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
    /// Last hydrate error, redacted.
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
    /// Replica apply/RCU operations.
    pub applies: u64,
    /// LRU evictions.
    pub evictions: u64,
    /// Why the last eviction ran.
    pub last_eviction_reason: Option<String>,
    /// What the last eviction dropped.
    pub last_evicted_kind: Option<String>,
    /// When the last eviction ran, Unix ms.
    pub last_eviction_at_ms: i64,
}

/// Auth + routing fields applied together from `save_*_auth_update`.
#[derive(Debug, Clone, PartialEq, Eq)]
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

static LIVE: std::sync::OnceLock<Arc<LocalDispatchCache>> = std::sync::OnceLock::new();

/// Process-local dispatch replica.
pub struct LocalDispatchCache {
    replica: ArcSwap<DispatchReplica>,
    ready: AtomicBool,
    hydrated: AtomicBool,
    apply_seq: AtomicU64,
    max_bytes: AtomicU64,
    last_hydrate_error: ArcSwap<Option<String>>,
    last_eviction_reason: ArcSwap<Option<String>>,
    last_evicted_kind: ArcSwap<Option<String>>,
    last_eviction_at_ms: AtomicI64,
    source: std::sync::OnceLock<Arc<dyn DispatchSource>>,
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
    valkey_mirrors: AtomicU64,
    valkey_mirror_errors: AtomicU64,
    inventory_lists_local: AtomicU64,
    inventory_lists_valkey: AtomicU64,
    inventory_lists_postgres: AtomicU64,
    applies: AtomicU64,
    evictions: AtomicU64,
}

impl LocalDispatchCache {
    /// Build a ready cache from an in-memory replica. Used by tests.
    pub fn from_ready_replica(replica: DispatchReplica) -> Arc<Self> {
        Arc::new(Self {
            replica: ArcSwap::from_pointee(replica),
            ready: AtomicBool::new(true),
            hydrated: AtomicBool::new(true),
            apply_seq: AtomicU64::new(1),
            max_bytes: AtomicU64::new(llm_access_core::store::DEFAULT_DISPATCH_CACHE_MAX_BYTES),
            last_hydrate_error: ArcSwap::from_pointee(None),
            last_eviction_reason: ArcSwap::from_pointee(None),
            last_evicted_kind: ArcSwap::from_pointee(None),
            last_eviction_at_ms: AtomicI64::new(0),
            source: std::sync::OnceLock::new(),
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
            valkey_mirrors: AtomicU64::new(0),
            valkey_mirror_errors: AtomicU64::new(0),
            inventory_lists_local: AtomicU64::new(0),
            inventory_lists_valkey: AtomicU64::new(0),
            inventory_lists_postgres: AtomicU64::new(0),
            applies: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        })
    }

    /// Empty cache that is already serving (lazy fill on miss).
    pub fn empty() -> Arc<Self> {
        let cache = Self::from_ready_replica(DispatchReplica::default());
        cache.hydrated.store(false, Ordering::Release);
        cache
    }

    /// Process-wide replica when the API constructed one.
    pub fn live() -> Option<Arc<Self>> {
        LIVE.get().cloned()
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

    #[allow(dead_code, reason = "Valkey-first lazy fill lands after Postgres slice fill")]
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
    ) -> (crate::records::RuntimeConfigRecord, std::collections::HashMap<String, GroupEntry>) {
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
            algorithm: "lru_tokens_and_views",
            pinned: "key_hashes",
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
        }
    }

    fn next_seq(&self) -> u64 {
        self.apply_seq
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1)
    }

    fn rcu_quiet(&self, update: impl FnOnce(&mut DispatchReplica)) {
        let current = self.replica.load_full();
        let mut next = (*current).clone();
        update(&mut next);
        self.replica.store(Arc::new(next));
    }

    fn rcu(&self, update: impl FnOnce(&mut DispatchReplica)) {
        let current = self.replica.load_full();
        let mut next = (*current).clone();
        update(&mut next);
        self.replica.store(Arc::new(next));
        self.applies.fetch_add(1, Ordering::Relaxed);
        self.evict_until_under_cap("over_cap");
    }

    fn evict_until_under_cap(&self, reason: &str) {
        let cap = self.max_bytes.load(Ordering::Acquire);
        loop {
            let current = self.replica.load_full();
            if estimate_bytes(&current) <= cap {
                return;
            }
            let mut next = (*current).clone();
            let Some(kind) = evict_coldest(&mut next) else {
                return;
            };
            self.replica.store(Arc::new(next));
            self.evictions.fetch_add(1, Ordering::Relaxed);
            self.last_eviction_reason
                .store(Arc::new(Some(reason.to_string())));
            self.last_evicted_kind
                .store(Arc::new(Some(kind.to_string())));
            self.last_eviction_at_ms.store(unix_ms(), Ordering::Relaxed);
        }
    }
}

fn evict_coldest(replica: &mut DispatchReplica) -> Option<&'static str> {
    #[derive(Clone, Copy)]
    enum Kind {
        KiroToken,
        CodexToken,
        KiroView,
        CodexView,
    }
    let mut best: Option<(i64, Kind, String)> = None;
    let consider = |best: &mut Option<(i64, Kind, String)>, access: i64, kind: Kind, name: &str| {
        if best
            .as_ref()
            .is_none_or(|(best_access, _, _)| access <= *best_access)
        {
            *best = Some((access, kind, name.to_string()));
        }
    };
    for (name, entry) in &replica.tokens.kiro_auth {
        consider(&mut best, entry.last_access_ms, Kind::KiroToken, name);
    }
    for (name, entry) in &replica.tokens.codex_auth {
        consider(&mut best, entry.last_access_ms, Kind::CodexToken, name);
    }
    for (name, entry) in &replica.routing.kiro_accounts {
        consider(&mut best, entry.last_access_ms, Kind::KiroView, name);
    }
    for (name, entry) in &replica.routing.codex_accounts {
        consider(&mut best, entry.last_access_ms, Kind::CodexView, name);
    }
    let (_, kind, name) = best?;
    match kind {
        Kind::KiroToken => {
            replica.tokens.kiro_auth.remove(&name);
            Some("kiro_token")
        },
        Kind::CodexToken => {
            replica.tokens.codex_auth.remove(&name);
            Some("codex_token")
        },
        Kind::KiroView => {
            replica.routing.kiro_accounts.remove(&name);
            Some("kiro_view")
        },
        Kind::CodexView => {
            replica.routing.codex_accounts.remove(&name);
            Some("codex_view")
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
    let token_bytes = replica
        .tokens
        .kiro_auth
        .values()
        .chain(replica.tokens.codex_auth.values())
        .map(|entry| entry.auth_json.len())
        .sum::<usize>();
    let key_bytes = replica
        .routing
        .keys_by_id
        .values()
        .map(|key| {
            key.selected_account_names
                .iter()
                .map(String::len)
                .sum::<usize>()
        })
        .sum::<usize>();
    (token_bytes
        .saturating_add(key_bytes)
        .saturating_add(replica.routing.kiro_accounts.len().saturating_mul(1536))
        .saturating_add(replica.routing.codex_accounts.len().saturating_mul(1536))) as u64
}

#[cfg(test)]
mod tests;
