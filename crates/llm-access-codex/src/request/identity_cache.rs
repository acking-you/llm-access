//! Bounded hot cache for UUIDv7 aliases. Explicit aliases are committed to the
//! immutable control-store ledger before use; only derived identities expire.
use std::{
    collections::HashMap,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use llm_access_core::store::{CodexIdentityAlias, ControlStore};
use lru::LruCache;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::error::{bad_request, internal_error, CodexGatewayResult};

/// Hard ceiling for the hot cache and its acceleration snapshot, not the
/// ledger.
pub const MAX_IDENTITY_CACHE_ENTRIES: usize = 65_536;
/// Maximum distinct aliases held by one request during projection.
pub const MAX_REQUEST_IDENTITY_REFERENCES: usize = 4_096;

/// Capacity and sliding idle expiry, shared with account-affinity settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodexIdentityCacheConfig {
    /// Zero disables hot-cache retention; ledger-backed identity remains
    /// stable.
    pub max_entries: usize,
    /// Hot-cache idle lifetime of explicit aliases (at most seven days).
    pub session_ttl: Duration,
    /// Idle lifetime of identities derived from generic client requests.
    pub derived_ttl: Duration,
}

impl Default for CodexIdentityCacheConfig {
    fn default() -> Self {
        use llm_access_core::store::*;
        Self {
            max_entries: DEFAULT_CODEX_SESSION_AFFINITY_MAX_ENTRIES as usize,
            session_ttl: Duration::from_secs(DEFAULT_CODEX_SESSION_AFFINITY_TTL_SECONDS),
            derived_ttl: Duration::from_secs(DEFAULT_CODEX_FALLBACK_AFFINITY_TTL_SECONDS),
        }
    }
}

impl CodexIdentityCacheConfig {
    fn normalized(self) -> Self {
        let max_ttl = Duration::from_secs(7 * 24 * 60 * 60);
        Self {
            max_entries: self.max_entries.min(MAX_IDENTITY_CACHE_ENTRIES),
            session_ttl: self.session_ttl.min(max_ttl),
            derived_ttl: self.derived_ttl.min(max_ttl),
        }
    }
    fn ttl(self, derived: bool) -> Duration {
        if derived {
            self.derived_ttl
        } else {
            self.session_ttl
        }
    }
}

#[derive(Debug, Clone)]
struct Entry {
    id: Uuid,
    derived: bool,
    durable: bool,
    seen: Instant,
}

#[derive(Debug)]
struct Inner {
    entries: LruCache<[u8; 32], Entry>,
    config: CodexIdentityCacheConfig,
}

/// Process-owned, synchronized cache containing only fingerprints and UUIDs.
#[derive(Debug, Clone)]
pub struct CodexIdentityCache {
    inner: Arc<Mutex<Inner>>,
}

impl Default for CodexIdentityCache {
    fn default() -> Self {
        Self::new(CodexIdentityCacheConfig::default())
    }
}

impl CodexIdentityCache {
    /// Construct an empty cache with normalized resource bounds.
    pub fn new(config: CodexIdentityCacheConfig) -> Self {
        let config = config.normalized();
        Self {
            inner: Arc::new(Mutex::new(Inner {
                entries: LruCache::new(
                    NonZeroUsize::new(config.max_entries.max(1)).expect("positive capacity"),
                ),
                config,
            })),
        }
    }

    /// Apply live limits, evicting immediately when capacity is reduced.
    pub fn configure(&self, config: CodexIdentityCacheConfig) {
        let config = config.normalized();
        let mut inner = self.inner.lock().expect("identity cache");
        if inner.config == config {
            return;
        }
        if config.max_entries == 0 {
            inner.entries.clear();
        } else if config.session_ttl.is_zero() || config.derived_ttl.is_zero() {
            let disabled: Vec<_> = inner
                .entries
                .iter()
                .filter(|(_, entry)| config.ttl(entry.derived).is_zero())
                .map(|(key, _)| *key)
                .collect();
            for key in disabled {
                inner.entries.pop(&key);
            }
        }
        inner
            .entries
            .resize(NonZeroUsize::new(config.max_entries.max(1)).expect("positive capacity"));
        inner.config = config;
    }

    /// A request keeps its own small alias set, so eviction, disabled caching,
    /// or a runtime config change cannot split repeated references mid-request.
    pub fn scope(&self) -> CodexIdentityScope {
        CodexIdentityScope {
            cache: self.clone(),
            local: HashMap::new(),
            pending: HashMap::new(),
        }
    }

    fn resolve_entry(&self, key: [u8; 32], derived: bool, now: Instant) -> (Uuid, bool) {
        let mut inner = self.inner.lock().expect("identity cache");
        let ttl = inner.config.ttl(derived);
        if inner.config.max_entries == 0 || ttl.is_zero() {
            return (Uuid::now_v7(), false);
        }
        if let Some(entry) = inner.entries.get_mut(&key) {
            if entry.derived == derived && now.saturating_duration_since(entry.seen) < ttl {
                entry.seen = now;
                return (entry.id, entry.durable);
            }
        }
        let id = Uuid::now_v7();
        inner.entries.put(key, Entry {
            id,
            derived,
            durable: false,
            seen: now,
        });
        (id, false)
    }

    #[cfg(test)]
    fn resolve(&self, key: [u8; 32], derived: bool, now: Instant) -> Uuid {
        self.resolve_entry(key, derived, now).0
    }

    /// Capture unexpired entries in MRU order with portable wall timestamps.
    pub fn snapshot(&self, now: Instant, wall_ms: i64) -> CodexIdentityCacheSnapshot {
        let mut inner = self.inner.lock().expect("identity cache");
        let config = inner.config;
        // Iteration is MRU first. Preserve that order through restore.
        let rows = inner
            .entries
            .iter()
            .filter(|(_, entry)| {
                now.saturating_duration_since(entry.seen) < config.ttl(entry.derived)
            })
            .map(|(key, entry)| SnapshotEntry {
                key: *key,
                id: entry.id,
                derived: entry.derived,
                durable: entry.durable,
                seen_ms: wall_ms.saturating_sub(
                    now.saturating_duration_since(entry.seen)
                        .as_millis()
                        .min(i64::MAX as u128) as i64,
                ),
            })
            .collect();
        let expired: Vec<_> = inner
            .entries
            .iter()
            .filter(|(_, entry)| {
                now.saturating_duration_since(entry.seen) >= config.ttl(entry.derived)
            })
            .map(|(key, _)| *key)
            .collect();
        for key in expired {
            inner.entries.pop(&key);
        }
        CodexIdentityCacheSnapshot {
            version: 1,
            rows,
        }
    }

    /// Validate before publishing; a corrupt snapshot cannot partially replace
    /// a live cache. Retained legacy v5 aliases remain valid; new IDs use v7.
    pub fn restore(
        &self,
        snapshot: CodexIdentityCacheSnapshot,
        now: Instant,
        wall_ms: i64,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(snapshot.version == 1, "unsupported Codex identity cache snapshot");
        anyhow::ensure!(
            snapshot.rows.len() <= MAX_IDENTITY_CACHE_ENTRIES,
            "Codex identity snapshot exceeds capacity"
        );
        anyhow::ensure!(
            snapshot
                .rows
                .iter()
                .all(|row| row.durable || matches!(row.id.get_version_num(), 5 | 7)),
            "invalid Codex identity cache UUID"
        );
        let mut inner = self.inner.lock().expect("identity cache");
        let mut entries = LruCache::new(
            NonZeroUsize::new(inner.config.max_entries.max(1)).expect("positive capacity"),
        );
        let live_rows = snapshot
            .rows
            .into_iter()
            .filter(|row| {
                Duration::from_millis(wall_ms.saturating_sub(row.seen_ms).max(0) as u64)
                    < inner.config.ttl(row.derived)
            })
            .take(inner.config.max_entries)
            .collect::<Vec<_>>();
        for row in live_rows.into_iter().rev() {
            let age = Duration::from_millis(wall_ms.saturating_sub(row.seen_ms).max(0) as u64);
            let seen = now
                .checked_sub(age)
                .ok_or_else(|| anyhow::anyhow!("invalid identity snapshot age"))?;
            entries.put(row.key, Entry {
                id: row.id,
                derived: row.derived,
                // Restoring a cache is not proof that an alias was committed.
                // The first request reconciles it against the ledger.
                durable: false,
                seen,
            });
        }
        inner.entries = entries;
        Ok(())
    }

    /// Return aggregate limits and occupancy without exposing identities.
    pub fn diagnostics(&self) -> serde_json::Value {
        let inner = self.inner.lock().expect("identity cache");
        serde_json::json!({"entries":inner.entries.len(),"max_entries":inner.config.max_entries,
            "session_ttl_seconds":inner.config.session_ttl.as_secs(),"derived_ttl_seconds":inner.config.derived_ttl.as_secs(),
            "max_request_references":MAX_REQUEST_IDENTITY_REFERENCES,"uuid_version":7})
    }
}

/// Versioned durable alias cache; no client strings or credentials are stored.
#[derive(Debug, Serialize, Deserialize)]
pub struct CodexIdentityCacheSnapshot {
    version: u32,
    rows: Vec<SnapshotEntry>,
}

impl CodexIdentityCacheSnapshot {
    /// Import all retained explicit aliases when upgrading from cache-only
    /// persistence, including rows whose hot-cache TTL has elapsed.
    pub fn aliases(&self) -> anyhow::Result<Vec<CodexIdentityAlias>> {
        anyhow::ensure!(self.version == 1, "unsupported Codex identity cache snapshot");
        anyhow::ensure!(
            self.rows.len() <= MAX_IDENTITY_CACHE_ENTRIES,
            "identity snapshot too large"
        );
        self.rows
            .iter()
            .filter(|row| !row.derived)
            .map(|row| {
                anyhow::ensure!(
                    row.durable || matches!(row.id.get_version_num(), 5 | 7),
                    "invalid identity cache UUID"
                );
                Ok(alias(row.key, row.id))
            })
            .collect()
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct SnapshotEntry {
    key: [u8; 32],
    id: Uuid,
    derived: bool,
    #[serde(default)]
    durable: bool,
    seen_ms: i64,
}

/// Request-local aliases remain consistent during global eviction.
pub struct CodexIdentityScope {
    cache: CodexIdentityCache,
    local: HashMap<[u8; 32], Uuid>,
    pending: HashMap<[u8; 32], Uuid>,
}

impl CodexIdentityScope {
    /// Resolve a length-delimited identity, allocating UUIDv7 on a cache miss.
    pub fn resolve(&mut self, parts: &[&str], derived: bool) -> CodexGatewayResult<String> {
        let key = fingerprint(parts);
        if let Some(id) = self.local.get(&key) {
            return Ok(id.to_string());
        }
        if self.local.len() >= MAX_REQUEST_IDENTITY_REFERENCES {
            return Err(bad_request("Too many Codex identity references in one request"));
        }
        let (id, durable) = self.cache.resolve_entry(key, derived, Instant::now());
        if !derived && !durable {
            self.pending.insert(key, id);
        }
        self.local.insert(key, id);
        Ok(id.to_string())
    }

    /// Resolve a session, thread, turn, or window within one account and key.
    pub fn account_node(
        &mut self,
        account: &str,
        owner: &str,
        node: &str,
    ) -> CodexGatewayResult<String> {
        self.resolve(&["account-node", account, owner, node], false)
    }

    /// Keep an admitted assignment authoritative within a request. Persisted
    /// bindings are imported into the ledger before admission starts.
    pub fn seed_node(
        &mut self,
        account: &str,
        owner: &str,
        node: &str,
        id: &str,
    ) -> CodexGatewayResult<()> {
        let key = fingerprint(&["account-node", account, owner, node]);
        if !self.local.contains_key(&key) && self.local.len() >= MAX_REQUEST_IDENTITY_REFERENCES {
            return Err(bad_request("Too many Codex identity references in one request"));
        }
        let id = Uuid::parse_str(id).map_err(|_| bad_request("Invalid admitted Codex identity"))?;
        self.local.insert(key, id);
        self.pending.remove(&key);
        Ok(())
    }

    /// Commit all new explicit aliases before sending the request. A concurrent
    /// writer or a cold cache can return an older canonical UUID; in that case
    /// the caller must rebuild its projection from the original request using
    /// this same scope. No mutex is held over database I/O.
    pub async fn persist(&mut self, store: &dyn ControlStore) -> CodexGatewayResult<bool> {
        if self.pending.is_empty() {
            return Ok(false);
        }
        let proposed: Vec<_> = self
            .pending
            .iter()
            .map(|(key, id)| alias(*key, *id))
            .collect();
        let canonical = store
            .resolve_codex_identity_aliases(&proposed)
            .await
            .map_err(|error| internal_error("persist Codex identity aliases", error))?;
        let expected: HashMap<_, _> = self
            .pending
            .keys()
            .map(|key| (hex_key(key), *key))
            .collect();
        let mut resolved = HashMap::new();
        for row in canonical {
            let key = expected.get(&row.fingerprint).ok_or_else(|| {
                internal_error("resolve Codex identity", "unexpected fingerprint")
            })?;
            let id = Uuid::parse_str(&row.id)
                .map_err(|error| internal_error("resolve Codex identity UUID", error))?;
            if resolved.insert(*key, id).is_some() {
                return Err(internal_error("resolve Codex identity", "duplicate fingerprint"));
            }
        }
        if resolved.len() != expected.len() {
            return Err(internal_error("resolve Codex identity", "incomplete ledger result"));
        }
        let mut changed = false;
        let now = Instant::now();
        let mut inner = self.cache.inner.lock().expect("identity cache");
        for (key, id) in resolved {
            changed |= self.local.insert(key, id) != Some(id);
            if inner.config.max_entries > 0 && !inner.config.session_ttl.is_zero() {
                inner.entries.put(key, Entry {
                    id,
                    derived: false,
                    durable: true,
                    seen: now,
                });
            }
        }
        self.pending.clear();
        Ok(changed)
    }
}

/// Seed a historical admitted node into the immutable alias ledger.
pub fn codex_account_node_alias(
    account: &str,
    owner: &str,
    node: &str,
    id: &str,
) -> anyhow::Result<CodexIdentityAlias> {
    Ok(alias(fingerprint(&["account-node", account, owner, node]), Uuid::parse_str(id)?))
}

fn alias(key: [u8; 32], id: Uuid) -> CodexIdentityAlias {
    CodexIdentityAlias {
        fingerprint: hex_key(&key),
        id: id.to_string(),
    }
}

fn hex_key(key: &[u8; 32]) -> String {
    use std::fmt::Write;
    let mut output = String::with_capacity(64);
    for byte in key {
        write!(output, "{byte:02x}").expect("write to String");
    }
    output
}

fn fingerprint(parts: &[&str]) -> [u8; 32] {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    hash.finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(max_entries: usize) -> CodexIdentityCacheConfig {
        CodexIdentityCacheConfig {
            max_entries,
            session_ttl: Duration::from_secs(60),
            derived_ttl: Duration::from_secs(10),
        }
    }

    #[test]
    fn uuid_v7_is_stable_concurrent_and_separated_by_namespace_account_and_owner() {
        let cache = CodexIdentityCache::new(config(16));
        let original = cache
            .scope()
            .account_node("account", "key", "client")
            .expect("UUID");
        assert_eq!(Uuid::parse_str(&original).expect("UUID").get_version_num(), 7);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    assert_eq!(
                        cache
                            .scope()
                            .account_node("account", "key", "client")
                            .expect("UUID"),
                        original
                    );
                });
            }
        });
        for parts in [
            ["account-node", "other-account", "key", "client"],
            ["account-node", "account", "other-key", "client"],
            ["account-cache", "account", "key", "client"],
        ] {
            assert_ne!(cache.scope().resolve(&parts, false).expect("UUID"), original);
        }
        assert_ne!(fingerprint(&["ab", "c"]), fingerprint(&["a", "bc"]));
    }

    #[test]
    fn lru_sliding_expiry_and_live_limits_bound_retention() {
        let cache = CodexIdentityCache::new(config(2));
        let now = Instant::now();
        let a = fingerprint(&["a"]);
        let b = fingerprint(&["b"]);
        let first = cache.resolve(a, false, now);
        let old_b = cache.resolve(b, true, now);
        assert_eq!(cache.resolve(a, false, now + Duration::from_secs(59)), first);
        assert_eq!(cache.resolve(a, false, now + Duration::from_secs(61)), first);
        assert_ne!(cache.resolve(b, true, now + Duration::from_secs(10)), old_b);
        cache.resolve(fingerprint(&["c"]), false, now);
        assert_ne!(cache.resolve(a, false, now), first, "least recently used entry is evicted");
        assert_eq!(cache.diagnostics()["entries"], 2);
        cache.configure(config(1));
        assert_eq!(cache.diagnostics()["entries"], 1);
        let current = cache.resolve(a, false, now);
        assert_ne!(
            cache.resolve(a, false, now + Duration::from_secs(60)),
            current,
            "expiry is inclusive"
        );
        cache.configure(CodexIdentityCacheConfig {
            max_entries: usize::MAX,
            session_ttl: Duration::MAX,
            derived_ttl: Duration::MAX,
        });
        assert_eq!(cache.diagnostics()["max_entries"], MAX_IDENTITY_CACHE_ENTRIES);
        assert_eq!(cache.diagnostics()["session_ttl_seconds"], 604800);
        cache.configure(CodexIdentityCacheConfig {
            session_ttl: Duration::ZERO,
            ..config(4)
        });
        assert_eq!(
            cache.diagnostics()["entries"],
            0,
            "disabled aliases cannot reappear after re-enabling"
        );
    }

    #[test]
    fn request_scope_survives_eviction_and_disabled_retention_but_has_a_hard_limit() {
        let cache = CodexIdentityCache::new(config(1));
        let mut scope = cache.scope();
        let original = scope.account_node("a", "key", "root").expect("UUID");
        cache
            .scope()
            .account_node("a", "key", "evict")
            .expect("UUID");
        cache.configure(config(0));
        assert_eq!(scope.account_node("a", "key", "root").expect("UUID"), original);
        assert_ne!(
            cache
                .scope()
                .account_node("a", "key", "root")
                .expect("UUID"),
            original
        );
        for index in 1..MAX_REQUEST_IDENTITY_REFERENCES {
            scope
                .resolve(&[&index.to_string()], false)
                .expect("within request budget");
        }
        assert_eq!(
            scope
                .resolve(&["overflow"], false)
                .expect_err("bounded request")
                .status,
            http::StatusCode::BAD_REQUEST
        );
        assert_eq!(cache.diagnostics()["entries"], 0);
        cache.configure(CodexIdentityCacheConfig {
            session_ttl: Duration::ZERO,
            ..config(4)
        });
        let first = cache
            .scope()
            .account_node("a", "key", "root")
            .expect("UUID");
        assert_ne!(
            cache
                .scope()
                .account_node("a", "key", "root")
                .expect("UUID"),
            first
        );
        assert_eq!(cache.diagnostics()["entries"], 0);
    }

    #[test]
    fn snapshot_preserves_ids_lru_and_idle_age_without_storing_client_strings() {
        let cache = CodexIdentityCache::new(config(3));
        let now = Instant::now();
        let wall = 2_000_000_000_000;
        let a = fingerprint(&["private-client-root"]);
        let b = fingerprint(&["private-caller-credential"]);
        let a_id = cache.resolve(a, false, now);
        cache.resolve(b, true, now);
        let snapshot = cache.snapshot(now + Duration::from_secs(5), wall + 5000);
        let json = serde_json::to_string(&snapshot).expect("snapshot JSON");
        assert!(!json.contains("private-"));
        let restored = CodexIdentityCache::new(config(1));
        restored
            .restore(
                serde_json::from_str(&json).expect("snapshot"),
                now + Duration::from_secs(10),
                wall + 10000,
            )
            .expect("restore");
        assert_eq!(
            restored.diagnostics()["entries"],
            1,
            "expired MRU does not displace live older row"
        );
        assert_eq!(restored.resolve(a, false, now + Duration::from_secs(10)), a_id);
        let restored = CodexIdentityCache::new(config(3));
        restored
            .restore(snapshot, now + Duration::from_secs(60), wall + 60000)
            .expect("restore");
        assert_eq!(restored.diagnostics()["entries"], 0, "downtime counts toward TTL");

        let snapshot = cache.snapshot(now + Duration::from_secs(5), wall + 5000);
        let restored = CodexIdentityCache::new(config(2));
        restored
            .restore(snapshot, now + Duration::from_secs(5), wall + 5000)
            .expect("restore");
        restored.resolve(fingerprint(&["new"]), false, now + Duration::from_secs(5));
        assert!(
            !restored.inner.lock().expect("cache").entries.contains(&a),
            "restore preserves MRU order"
        );
    }

    #[test]
    fn corrupt_snapshot_cannot_replace_live_cache_and_admitted_legacy_ids_stay_request_local() {
        let cache = CodexIdentityCache::new(config(4));
        let original = cache
            .scope()
            .account_node("a", "key", "root")
            .expect("UUID");
        let now = Instant::now();
        let wall = 2_000_000_000_000;
        let mut bad = cache.snapshot(now, wall);
        bad.version = 99;
        assert!(cache.restore(bad, now, wall).is_err());
        let mut bad = cache.snapshot(now, wall);
        bad.rows[0].id = Uuid::new_v4();
        assert!(cache.restore(bad, now, wall).is_err());
        assert_eq!(
            cache
                .scope()
                .account_node("a", "key", "root")
                .expect("UUID"),
            original
        );
        let mut scope = cache.scope();
        let legacy = Uuid::new_v5(&Uuid::NAMESPACE_OID, b"old-sent-session").to_string();
        scope
            .seed_node("a", "key", "root", &legacy)
            .expect("sent binding");
        assert_eq!(scope.account_node("a", "key", "root").expect("UUID"), legacy);
        assert_eq!(
            cache
                .scope()
                .account_node("a", "key", "root")
                .expect("UUID"),
            original
        );
    }
}
