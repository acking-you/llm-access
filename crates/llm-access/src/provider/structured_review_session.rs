//! Codex Guardian-compatible reviewer thread reuse.
//!
//! A Guardian request has three distinct identities: the root `session-id`,
//! the Guardian's own `thread-id`, and a parent-thread-scoped prompt cache key.
//! This manager owns only the reviewer thread lifecycle. Sequential reviews
//! for one source thread reuse a trunk reviewer; a concurrent review gets an
//! ephemeral thread, matching Codex's trunk/fork behavior without allowing two
//! in-flight requests to claim the same reviewer thread.

use std::{num::NonZeroUsize, sync::Mutex, time::Instant};

use lru::LruCache;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::{codex_session_affinity::CodexAffinityRuntimeConfig, StructuredReviewKind};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ReviewSessionKey {
    kind: StructuredReviewKind,
    source_key_id: String,
    source_session_id: String,
    parent_thread_id: String,
    policy_fingerprint: String,
}

#[derive(Debug, Clone)]
struct ReviewSessionEntry {
    thread_id: String,
    review_lock: std::sync::Arc<Semaphore>,
    last_seen: Instant,
}

struct ReviewSessionInner {
    capacity: usize,
    entries: LruCache<ReviewSessionKey, ReviewSessionEntry>,
}

pub(super) struct StructuredReviewSessionManager {
    inner: Mutex<ReviewSessionInner>,
}

pub(super) struct StructuredReviewSessionLease {
    thread_id: String,
    trunk_key: Option<ReviewSessionKey>,
    _trunk_permit: Option<OwnedSemaphorePermit>,
}

impl StructuredReviewSessionLease {
    pub(super) fn thread_id(&self) -> &str {
        &self.thread_id
    }
}

impl Default for StructuredReviewSessionManager {
    fn default() -> Self {
        Self::new(llm_access_core::store::DEFAULT_CODEX_SESSION_AFFINITY_MAX_ENTRIES as usize)
    }
}

impl StructuredReviewSessionManager {
    fn new(max_entries: usize) -> Self {
        let capacity = max_entries.max(1);
        Self {
            inner: Mutex::new(ReviewSessionInner {
                capacity,
                entries: LruCache::new(NonZeroUsize::new(capacity).expect("capacity is non-zero")),
            }),
        }
    }

    pub(super) fn acquire(
        &self,
        kind: StructuredReviewKind,
        source_key_id: &str,
        source_session_id: &str,
        parent_thread_id: &str,
        policy_fingerprint: &str,
        config: &CodexAffinityRuntimeConfig,
    ) -> StructuredReviewSessionLease {
        if config.max_entries == 0 || config.session_ttl.is_zero() {
            return ephemeral_lease();
        }

        let key = ReviewSessionKey {
            kind,
            source_key_id: source_key_id.to_string(),
            source_session_id: source_session_id.to_string(),
            parent_thread_id: parent_thread_id.to_string(),
            policy_fingerprint: policy_fingerprint.to_string(),
        };
        let now = Instant::now();
        let entry = {
            let mut inner = self.reconfigure(config.max_entries);
            let expired = inner
                .entries
                .peek(&key)
                .is_some_and(|entry| now.duration_since(entry.last_seen) > config.session_ttl);
            if expired {
                inner.entries.pop(&key);
            }
            if let Some(entry) = inner.entries.get_mut(&key) {
                entry.last_seen = now;
                entry.clone()
            } else {
                let entry = ReviewSessionEntry {
                    thread_id: uuid::Uuid::now_v7().to_string(),
                    review_lock: std::sync::Arc::new(Semaphore::new(1)),
                    last_seen: now,
                };
                inner.entries.put(key.clone(), entry.clone());
                entry
            }
        };

        match entry.review_lock.try_acquire_owned() {
            Ok(permit) => StructuredReviewSessionLease {
                thread_id: entry.thread_id,
                trunk_key: Some(key),
                _trunk_permit: Some(permit),
            },
            Err(_) => ephemeral_lease(),
        }
    }

    /// Drop a failed trunk so the next review starts with a fresh thread.
    /// Codex Guardian keeps its trunk only after a completed review outcome.
    pub(super) fn invalidate(&self, lease: &StructuredReviewSessionLease) {
        let Some(key) = lease.trunk_key.as_ref() else {
            return;
        };
        let mut inner = self.inner.lock().expect("structured review session mutex");
        let is_current = inner
            .entries
            .peek(key)
            .is_some_and(|entry| entry.thread_id == lease.thread_id);
        if is_current {
            inner.entries.pop(key);
        }
    }

    fn reconfigure(&self, max_entries: usize) -> std::sync::MutexGuard<'_, ReviewSessionInner> {
        let capacity = max_entries.max(1);
        let mut inner = self.inner.lock().expect("structured review session mutex");
        if inner.capacity != capacity {
            inner.capacity = capacity;
            inner
                .entries
                .resize(NonZeroUsize::new(capacity).expect("capacity is non-zero"));
        }
        inner
    }
}

fn ephemeral_lease() -> StructuredReviewSessionLease {
    StructuredReviewSessionLease {
        thread_id: uuid::Uuid::now_v7().to_string(),
        trunk_key: None,
        _trunk_permit: None,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn config() -> CodexAffinityRuntimeConfig {
        CodexAffinityRuntimeConfig {
            max_entries: 8,
            session_ttl: Duration::from_secs(60),
            ..CodexAffinityRuntimeConfig::default()
        }
    }

    #[test]
    fn sequential_reviews_reuse_trunk_and_concurrent_review_forks() {
        let manager = StructuredReviewSessionManager::new(8);
        let config = config();
        let trunk = manager.acquire(
            StructuredReviewKind::CodexContent,
            "key-a",
            "session-a",
            "parent-a",
            "policy-a",
            &config,
        );
        let trunk_id = trunk.thread_id().to_string();
        let concurrent = manager.acquire(
            StructuredReviewKind::CodexContent,
            "key-a",
            "session-a",
            "parent-a",
            "policy-a",
            &config,
        );
        assert_ne!(concurrent.thread_id(), trunk_id);
        drop(trunk);

        let reused = manager.acquire(
            StructuredReviewKind::CodexContent,
            "key-a",
            "session-a",
            "parent-a",
            "policy-a",
            &config,
        );
        assert_eq!(reused.thread_id(), trunk_id);
        assert_eq!(
            uuid::Uuid::parse_str(reused.thread_id())
                .expect("reviewer UUID")
                .get_version_num(),
            7
        );
        manager.invalidate(&reused);
        drop(reused);
        let rebuilt = manager.acquire(
            StructuredReviewKind::CodexContent,
            "key-a",
            "session-a",
            "parent-a",
            "policy-a",
            &config,
        );
        assert_ne!(rebuilt.thread_id(), trunk_id);
    }
}
