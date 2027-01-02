//! Cache-first session identity and account ownership, scoped to an API key.
//! Bind before dispatch. Completion may record history, never replace
//! ownership.
pub(super) mod identity;
mod store;

use std::{
    collections::HashMap,
    num::NonZeroUsize,
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

use llm_access_store::request_cache::RequestCacheConfig;
use lru::LruCache;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const DEFAULT_MAX_ENTRIES: usize = 4_096;
const DEFAULT_TTL_SECONDS: u64 = 6 * 60 * 60;

pub(super) fn scoped_hash(parts: &[&str]) -> String {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    format!("{:x}", hash.finalize())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Binding {
    pub account: String,
    pub routing_identity: String,
    pub revision: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct HistoryIdentity {
    pub conversation_id: String,
    pub root_conversation_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "state", content = "identity")]
enum HistoryRecord {
    Unique(HistoryIdentity),
    Ambiguous,
}

#[derive(Debug)]
struct Record {
    value: String,
    updated: Instant,
}

#[derive(Debug)]
pub(crate) struct KiroSessionAffinity {
    // Tool ownership remains observable even with no Liftgate integration.
    pub(super) tool_ledger: llm_access_handoff::Ledger,
    records: Mutex<LruCache<String, Record>>,
    locks: crate::keyed_locks::KeyedLocks,
    backend: OnceLock<store::Store>,
    ttl: Duration,
}

impl KiroSessionAffinity {
    pub(super) fn from_env() -> Self {
        let capacity = std::env::var("LLM_ACCESS_KIRO_SESSION_AFFINITY_MAX_ENTRIES")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(DEFAULT_MAX_ENTRIES)
            .clamp(1, 65_536);
        let ttl = std::env::var("LLM_ACCESS_KIRO_SESSION_AFFINITY_TTL_SECONDS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(DEFAULT_TTL_SECONDS)
            .clamp(60, 24 * 3600);
        Self::new(capacity, Duration::from_secs(ttl))
    }

    fn new(capacity: usize, ttl: Duration) -> Self {
        Self {
            tool_ledger: Default::default(),
            records: Mutex::new(LruCache::new(
                NonZeroUsize::new(capacity.max(1)).expect("positive affinity capacity"),
            )),
            locks: crate::keyed_locks::KeyedLocks::default(),
            backend: OnceLock::new(),
            ttl,
        }
    }

    pub(crate) fn configure(&self, config: &RequestCacheConfig) -> anyhow::Result<()> {
        let store = store::Store::new(config)?;
        self.backend
            .set(store)
            .map_err(|_| anyhow::anyhow!("Kiro affinity store already configured"))
    }

    pub(super) fn persistent(&self) -> bool {
        self.backend.get().is_some()
    }

    /// Root + model ownership lets a branch inherit its parent account, while
    /// a different model's eligible pool does not overwrite the original model.
    pub(super) fn binding_key(key: &str, root: &str, model: &str) -> String {
        let canonical = llm_access_kiro::anthropic::converter::map_model(model);
        format!("binding:{}", scoped_hash(&[key, root, canonical.as_deref().unwrap_or(model)]))
    }

    pub(super) async fn lock(&self, key: &str) -> tokio::sync::OwnedMutexGuard<()> {
        self.locks.lock(key).await
    }

    fn local_get(&self, key: &str) -> Option<String> {
        let mut records = self.records.lock().expect("affinity records");
        let record = records.get(key)?;
        if record.updated.elapsed() > self.ttl {
            records.pop(key);
            return None;
        }
        Some(record.value.clone())
    }

    fn local_set(&self, key: &str, value: String) {
        self.records
            .lock()
            .expect("affinity records")
            .put(key.to_string(), Record {
                value,
                updated: Instant::now(),
            });
    }

    async fn get(&self, key: &str) -> anyhow::Result<Option<String>> {
        // A shared read is authoritative (including expiration/deletion).
        // On storage errors callers may explicitly use their known local owner
        // and must expose the persistence failure in Usage.
        if let Some(store) = self.backend.get() {
            let value = store.get(key).await?;
            match &value {
                Some(value) => self.local_set(key, value.clone()),
                None => {
                    self.records.lock().expect("affinity records").pop(key);
                },
            }
            Ok(value)
        } else {
            Ok(self.local_get(key))
        }
    }

    // Route hints never grant access to a node. Prefer the latest completed
    // reply and publish it locally before queuing the shared write. A stale
    // finalizer cannot overwrite a newer reply during a rolling upgrade.
    pub(super) async fn destination(&self, key: &str) -> (Option<String>, bool) {
        let local = self.local_get(key);
        let Some(store) = self.backend.get() else {
            return (local, false);
        };
        let Ok(Ok(remote)) = tokio::time::timeout(Duration::from_millis(100), store.get(key)).await
        else {
            return (local, true);
        };
        (local.max(remote), false)
    }

    pub(super) fn publish_destination(self: &std::sync::Arc<Self>, key: String, item: String) {
        if item.len() > 2048 {
            return;
        }
        {
            let mut cache = self.records.lock().expect("affinity records");
            if cache.peek(&key).is_some_and(|v| v.value >= item) {
                return;
            }
            cache.put(key.clone(), Record {
                value: item.clone(),
                updated: Instant::now(),
            });
        }
        if self.backend.get().is_some() {
            let this = self.clone();
            tokio::spawn(async move {
                if let Some(store) = this.backend.get() {
                    if store
                        .set_newer(&key, &item, this.ttl.min(Duration::from_secs(1800)))
                        .await
                        .is_err()
                    {
                        tracing::warn!("failed to share completed destination hint");
                    }
                }
            });
        }
    }

    pub(super) fn local_binding(&self, key: &str) -> Option<Binding> {
        serde_json::from_str(&self.local_get(key)?).ok()
    }

    pub(super) async fn binding(&self, key: &str) -> anyhow::Result<Option<Binding>> {
        self.get(key)
            .await?
            .map(|value| serde_json::from_str(&value).map_err(Into::into))
            .transpose()
    }

    /// The caller holds the local selection lock. CAS also covers other API
    /// processes; on conflict dispatch must use the winner, not its own permit.
    #[cfg(test)]
    pub(super) async fn bind(
        &self,
        key: &str,
        previous: Option<&Binding>,
        account: &str,
    ) -> anyhow::Result<Binding> {
        self.bind_identity(key, previous, account, account).await
    }

    pub(super) async fn bind_identity(
        &self,
        key: &str,
        previous: Option<&Binding>,
        account: &str,
        identity: &str,
    ) -> anyhow::Result<Binding> {
        let next = Binding {
            account: account.into(),
            routing_identity: identity.into(),
            revision: uuid::Uuid::new_v4().to_string(),
        };
        let value = serde_json::to_string(&next)?;
        let expected = previous.map(serde_json::to_string).transpose()?;
        let winner = if let Some(store) = self.backend.get() {
            store
                .compare_set(key, expected.as_deref(), &value, self.ttl)
                .await?
        } else {
            // Also reject stale local callers; success completions never call
            // this method, so an old stream cannot move ownership backwards.
            match self.local_get(key) {
                Some(old) if Some(old.as_str()) != expected.as_deref() => old,
                _ => value,
            }
        };
        let binding = serde_json::from_str(&winner)?;
        self.local_set(key, winner);
        Ok(binding)
    }

    pub(super) fn bind_local(&self, key: &str, account: &str, identity: &str) {
        self.local_set(
            key,
            serde_json::to_string(&Binding {
                account: account.into(),
                routing_identity: identity.into(),
                revision: uuid::Uuid::new_v4().to_string(),
            })
            .expect("binding JSON"),
        );
    }

    async fn put(&self, key: &str, value: String) -> anyhow::Result<()> {
        self.local_set(key, value.clone());
        if let Some(store) = self.backend.get() {
            store.set(key, &value, self.ttl).await?;
        }
        Ok(())
    }

    pub(super) async fn root(
        &self,
        key: &str,
        conversation: &str,
    ) -> anyhow::Result<Option<String>> {
        self.get(&format!("lineage:{}", scoped_hash(&[key, conversation])))
            .await?
            .map(|value| serde_json::from_str(&value).map_err(Into::into))
            .transpose()
    }

    pub(super) async fn remember_root(
        &self,
        key: &str,
        conversation: &str,
        root: &str,
    ) -> anyhow::Result<()> {
        self.put(
            &format!("lineage:{}", scoped_hash(&[key, conversation])),
            serde_json::to_string(root)?,
        )
        .await
    }

    pub(super) async fn history(
        &self,
        key: &str,
        hash: &str,
    ) -> anyhow::Result<Option<HistoryIdentity>> {
        let record = self
            .get(&format!("history:{}", scoped_hash(&[key, hash])))
            .await?
            .map(|value| serde_json::from_str::<HistoryRecord>(&value))
            .transpose()?;
        Ok(match record {
            Some(HistoryRecord::Unique(identity)) => Some(identity),
            _ => None,
        })
    }

    pub(super) async fn remember_history(
        &self,
        key: &str,
        hash: &str,
        identity: &HistoryIdentity,
    ) -> anyhow::Result<bool> {
        let key = format!("history:{}", scoped_hash(&[key, hash]));
        let _lock = self.lock(&key).await;
        let mut previous = self.get(&key).await?;
        for _ in 0..3 {
            let old = previous
                .as_deref()
                .map(serde_json::from_str::<HistoryRecord>)
                .transpose()?;
            let record = match old {
                None => HistoryRecord::Unique(identity.clone()),
                Some(HistoryRecord::Unique(old)) if old == *identity => HistoryRecord::Unique(old),
                _ => HistoryRecord::Ambiguous,
            };
            let value = serde_json::to_string(&record)?;
            let winner = if let Some(store) = self.backend.get() {
                store
                    .compare_set(&key, previous.as_deref(), &value, self.ttl)
                    .await?
            } else {
                value.clone()
            };
            self.local_set(&key, winner.clone());
            if winner == value {
                return Ok(matches!(record, HistoryRecord::Unique(_)));
            }
            previous = Some(winner);
        }
        anyhow::bail!("Kiro history reservation conflict")
    }

    pub(super) fn account_session_counts(&self) -> HashMap<String, usize> {
        self.records
            .lock()
            .expect("affinity records")
            .iter()
            .filter(|(key, record)| {
                key.starts_with("binding:") && record.updated.elapsed() <= self.ttl
            })
            .filter_map(|(_, record)| serde_json::from_str::<Binding>(&record.value).ok())
            .fold(HashMap::new(), |mut counts, binding| {
                *counts.entry(binding.account).or_default() += 1;
                counts
            })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[tokio::test]
    async fn reservations_are_atomic_and_stale_completion_cannot_replace_owner() {
        let affinity = Arc::new(KiroSessionAffinity::new(32, Duration::from_secs(60)));
        let key = KiroSessionAffinity::binding_key("key-a", "sess_root", "opus");
        let first = affinity
            .bind(&key, None, "account-a")
            .await
            .expect("affinity operation");
        let stale = affinity
            .bind(&key, None, "account-b")
            .await
            .expect("affinity operation");
        assert_eq!(stale, first);
        let second = affinity
            .bind(&key, Some(&first), "account-b")
            .await
            .expect("affinity operation");
        assert_eq!(
            affinity
                .bind(&key, Some(&first), "account-a")
                .await
                .expect("affinity operation"),
            second
        );
        assert_eq!(
            affinity
                .binding(&key)
                .await
                .expect("affinity operation")
                .expect("affinity operation")
                .account,
            "account-b"
        );
    }

    #[tokio::test]
    async fn lineage_and_history_are_key_scoped_and_model_bindings_are_independent() {
        let affinity = KiroSessionAffinity::new(32, Duration::from_secs(60));
        affinity
            .remember_root("a", "child", "root")
            .await
            .expect("affinity operation");
        assert_eq!(
            affinity
                .root("a", "child")
                .await
                .expect("affinity operation")
                .as_deref(),
            Some("root")
        );
        assert_eq!(
            affinity
                .root("b", "child")
                .await
                .expect("affinity operation"),
            None
        );
        let identity = HistoryIdentity {
            conversation_id: "child".into(),
            root_conversation_id: "root".into(),
        };
        affinity
            .remember_history("a", "hash", &identity)
            .await
            .expect("affinity operation");
        assert!(affinity
            .history("b", "hash")
            .await
            .expect("affinity operation")
            .is_none());
        assert_eq!(
            affinity
                .history("a", "hash")
                .await
                .expect("affinity operation")
                .expect("affinity operation")
                .root_conversation_id,
            "root"
        );
        assert_ne!(
            KiroSessionAffinity::binding_key("a", "root", "opus"),
            KiroSessionAffinity::binding_key("a", "root", "sonnet")
        );
        assert_ne!(scoped_hash(&["a:b", "c"]), scoped_hash(&["a", "b:c"]));
        assert_eq!(
            KiroSessionAffinity::binding_key("a", "root", "claude-opus-4-6-thinking"),
            KiroSessionAffinity::binding_key("a", "root", "claude-opus-4.6"),
            "aliases of the same upstream model retain the owner"
        );
    }

    #[tokio::test]
    async fn identical_history_from_independent_sessions_is_not_merged() {
        let affinity = KiroSessionAffinity::new(32, Duration::from_secs(60));
        let first = HistoryIdentity {
            conversation_id: "one".into(),
            root_conversation_id: "one".into(),
        };
        let second = HistoryIdentity {
            conversation_id: "two".into(),
            root_conversation_id: "two".into(),
        };
        assert!(affinity
            .remember_history("key", "same-history", &first)
            .await
            .expect("affinity operation"));
        assert!(!affinity
            .remember_history("key", "same-history", &second)
            .await
            .expect("affinity operation"));
        assert!(affinity
            .history("key", "same-history")
            .await
            .expect("affinity operation")
            .is_none());
        assert!(!affinity
            .remember_history("key", "same-history", &first)
            .await
            .expect("affinity operation"));
    }

    #[tokio::test]
    async fn parallel_first_turns_observe_the_reservation_before_dispatch() {
        let affinity = Arc::new(KiroSessionAffinity::new(32, Duration::from_secs(60)));
        let mut tasks = Vec::new();
        for index in 0..8 {
            let affinity = affinity.clone();
            tasks.push(tokio::spawn(async move {
                let _lock = affinity.lock("same").await;
                match affinity.binding("same").await.expect("affinity operation") {
                    Some(binding) => binding.account,
                    None => {
                        affinity
                            .bind("same", None, &format!("account-{index}"))
                            .await
                            .expect("affinity operation")
                            .account
                    },
                }
            }));
        }
        let mut accounts = std::collections::HashSet::new();
        for task in tasks {
            accounts.insert(task.await.expect("affinity operation"));
        }
        assert_eq!(accounts.len(), 1);
    }
}

#[cfg(test)]
mod persistence_tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated Redis/Valkey via LLM_ACCESS_TEST_VALKEY_URL"]
    async fn affinity_survives_restart_and_shared_cas_preserves_new_owner() {
        let config = RequestCacheConfig {
            url: std::env::var("LLM_ACCESS_TEST_VALKEY_URL").expect("isolated Valkey URL"),
            key_prefix: format!("sftest:kiro-affinity:{}", uuid::Uuid::new_v4()),
        };
        let key = KiroSessionAffinity::binding_key("api-key", "sess_root", "opus");
        let first = KiroSessionAffinity::new(32, Duration::from_secs(60));
        first.configure(&config).expect("affinity operation");
        let old = first
            .bind(&key, None, "alpha")
            .await
            .expect("affinity operation");
        first
            .remember_root("api-key", "sess_child", "sess_root")
            .await
            .expect("affinity operation");
        first
            .remember_history("api-key", "exact-history", &HistoryIdentity {
                conversation_id: "sess_child".into(),
                root_conversation_id: "sess_root".into(),
            })
            .await
            .expect("affinity operation");
        drop(first);

        let restarted = KiroSessionAffinity::new(32, Duration::from_secs(60));
        restarted.configure(&config).expect("affinity operation");
        assert_eq!(restarted.binding(&key).await.expect("affinity operation"), Some(old.clone()));
        assert_eq!(
            restarted
                .root("api-key", "sess_child")
                .await
                .expect("affinity operation")
                .as_deref(),
            Some("sess_root")
        );
        assert_eq!(
            restarted
                .history("api-key", "exact-history")
                .await
                .expect("affinity operation")
                .expect("affinity operation")
                .conversation_id,
            "sess_child"
        );
        assert!(restarted
            .history("other-key", "exact-history")
            .await
            .expect("affinity operation")
            .is_none());
        let new = restarted
            .bind(&key, Some(&old), "beta")
            .await
            .expect("affinity operation");
        let peer = KiroSessionAffinity::new(32, Duration::from_secs(60));
        peer.configure(&config).expect("affinity operation");
        assert_eq!(
            peer.bind(&key, Some(&old), "alpha")
                .await
                .expect("affinity operation"),
            new
        );
        assert_eq!(
            peer.binding(&key)
                .await
                .expect("affinity operation")
                .expect("affinity operation")
                .account,
            "beta"
        );
        // A reservation read before expiration may legitimately write after
        // expiration while waiting for capacity. Absence must allow the CAS.
        let expiring = KiroSessionAffinity::new(32, Duration::from_secs(1));
        expiring.configure(&config).expect("affinity operation");
        let expired = expiring
            .bind("expires", None, "alpha")
            .await
            .expect("affinity operation");
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert_eq!(
            expiring
                .bind("expires", Some(&expired), "beta")
                .await
                .expect("affinity operation")
                .account,
            "beta"
        );
    }
}
