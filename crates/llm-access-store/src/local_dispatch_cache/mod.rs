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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchCacheStats {
    /// Replica is serving reads.
    pub ready: bool,
    /// Routing epoch.
    pub routing_epoch: u64,
    /// Token epoch.
    pub token_epoch: u64,
    /// Last hydrate finish, Unix ms.
    pub hydrated_at_ms: i64,
    /// `now - hydrated_at`.
    pub routing_lag_ms: i64,
    /// Kiro account count.
    pub kiro_accounts: u64,
    /// Codex account count.
    pub codex_accounts: u64,
    /// Key count.
    pub keys: u64,
    /// Last hydrate error, redacted.
    pub last_hydrate_error: Option<String>,
    /// Rough RSS contribution estimate.
    pub estimated_bytes: u64,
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
    apply_seq: AtomicU64,
    last_hydrate_error: ArcSwap<Option<String>>,
    source: std::sync::OnceLock<Arc<dyn DispatchSource>>,
    hydrate_notify: tokio::sync::Notify,
    needs_hydrate: AtomicBool,
    last_token_seen_ms: AtomicI64,
}

impl LocalDispatchCache {
    /// Build a ready cache from an in-memory replica. Used by tests.
    pub fn from_ready_replica(replica: DispatchReplica) -> Arc<Self> {
        Arc::new(Self {
            replica: ArcSwap::from_pointee(replica),
            ready: AtomicBool::new(true),
            apply_seq: AtomicU64::new(1),
            last_hydrate_error: ArcSwap::from_pointee(None),
            source: std::sync::OnceLock::new(),
            hydrate_notify: tokio::sync::Notify::new(),
            needs_hydrate: AtomicBool::new(false),
            last_token_seen_ms: AtomicI64::new(0),
        })
    }

    /// Empty cache, not ready.
    pub fn empty() -> Arc<Self> {
        Arc::new(Self {
            replica: ArcSwap::from_pointee(DispatchReplica::default()),
            ready: AtomicBool::new(false),
            apply_seq: AtomicU64::new(1),
            last_hydrate_error: ArcSwap::from_pointee(None),
            source: std::sync::OnceLock::new(),
            hydrate_notify: tokio::sync::Notify::new(),
            needs_hydrate: AtomicBool::new(false),
            last_token_seen_ms: AtomicI64::new(0),
        })
    }

    /// Process-wide replica when the API flag is on.
    pub fn live() -> Option<Arc<Self>> {
        LIVE.get().cloned()
    }

    /// Whether reads may proceed.
    pub fn ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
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
            routing_epoch: replica.routing.routing_epoch,
            token_epoch: replica.tokens.token_epoch,
            hydrated_at_ms: replica.routing.hydrated_at_ms,
            routing_lag_ms: now_ms.saturating_sub(replica.routing.hydrated_at_ms),
            kiro_accounts: replica.routing.kiro_accounts.len() as u64,
            codex_accounts: replica.routing.codex_accounts.len() as u64,
            keys: replica.routing.keys_by_id.len() as u64,
            last_hydrate_error: (**self.last_hydrate_error.load()).clone(),
            estimated_bytes: estimate_bytes(&replica),
        }
    }

    fn next_seq(&self) -> u64 {
        self.apply_seq
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1)
    }

    fn rcu(&self, update: impl FnOnce(&mut DispatchReplica)) {
        let current = self.replica.load_full();
        let mut next = (*current).clone();
        update(&mut next);
        self.replica.store(Arc::new(next));
    }
}

fn unix_ms() -> i64 {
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
