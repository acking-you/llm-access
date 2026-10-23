//! Per-key rolling small-request counts. Only completed native Kiro calls
//! observe this state; request-local decisions survive summary reconstruction
//! and internal retries without counting the same client request twice.

use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use llm_access_kiro::cache_policy::KiroSmallRequestBurstPolicy;
use llm_access_support::gc::{GcMap, GcWheel};
use parking_lot::Mutex;
use serde::Serialize;
use tokio::time::Instant;

pub(super) const WINDOW_SECONDS: u64 = 300;
const MAX_TRACKED_REQUESTS: usize = 10;

pub(super) struct BurstTracker {
    // The size criterion belongs to the key so changing it starts a fresh
    // observation window. A count threshold change can reuse the same events.
    recent: Mutex<GcMap<(String, u32), Vec<Instant>>>,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub(super) struct BurstObservation {
    pub window_seconds: u64,
    pub max_input_tokens: u32,
    pub request_threshold: u32,
    /// Saturated at 10; this is enough for every supported trigger threshold.
    pub recent_small_requests: usize,
    pub triggered: bool,
}

pub(super) struct BurstRequest {
    tracker: Arc<BurstTracker>,
    key_id: String,
    observation: OnceLock<Option<BurstObservation>>,
}

impl std::fmt::Debug for BurstRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BurstRequest")
            .field("observation", &self.observation)
            .finish_non_exhaustive()
    }
}

impl BurstTracker {
    pub(super) fn new(gc: Arc<GcWheel>) -> Self {
        Self {
            recent: Mutex::new(GcMap::new(gc)),
        }
    }

    pub(super) fn request(self: &Arc<Self>, key_id: String) -> Arc<BurstRequest> {
        Arc::new(BurstRequest {
            tracker: self.clone(),
            key_id,
            observation: OnceLock::new(),
        })
    }

    fn record(&self, key_id: &str, max_input_tokens: u32, now: Instant) -> usize {
        let mut recent = self.recent.lock();
        let key = (key_id.to_owned(), max_input_tokens);
        let deadline = now + Duration::from_secs(WINDOW_SECONDS);
        if !recent.renew(&key, deadline) {
            recent.insert(key.clone(), Vec::with_capacity(MAX_TRACKED_REQUESTS), deadline);
        }
        let mut events = recent.get_mut(&key).expect("retained burst entry");
        events.retain(|time| {
            now.saturating_duration_since(*time) < Duration::from_secs(WINDOW_SECONDS)
        });
        events.push(now);
        events.sort_unstable();
        if events.len() > MAX_TRACKED_REQUESTS {
            events.remove(0);
        }
        events.len()
    }
}

impl BurstRequest {
    pub(super) fn observe_success(
        &self,
        policy: &KiroSmallRequestBurstPolicy,
        input: i64,
    ) -> Option<BurstObservation> {
        *self.observation.get_or_init(|| {
            if !policy.enabled || input <= 0 || input > i64::from(policy.max_input_tokens) {
                return None;
            }
            let count = self
                .tracker
                .record(&self.key_id, policy.max_input_tokens, Instant::now());
            Some(BurstObservation {
                window_seconds: WINDOW_SECONDS,
                max_input_tokens: policy.max_input_tokens,
                request_threshold: policy.request_threshold,
                recent_small_requests: count,
                triggered: count >= policy.request_threshold as usize,
            })
        })
    }

    pub(super) fn observation(&self) -> Option<BurstObservation> {
        self.observation.get().copied().flatten()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn burst_counts_are_key_isolated_bounded_and_expire_at_five_minutes() {
        let tracker = BurstTracker::new(GcWheel::new());
        let now = Instant::now();
        for count in 1..=12 {
            assert_eq!(tracker.record("a", 1000, now), count.min(10));
        }
        assert_eq!(tracker.record("b", 1000, now), 1);
        assert_eq!(tracker.record("a", 500, now), 1);
        assert_eq!(tracker.record("a", 1000, now + Duration::from_secs(299)), 10);
        assert_eq!(tracker.record("a", 1000, now + Duration::from_secs(300)), 2);
        assert_eq!(tracker.record("a", 1000, now + Duration::from_secs(600)), 1);
    }

    #[test]
    fn burst_decision_is_once_per_request_and_excludes_large_inputs() {
        let tracker = Arc::new(BurstTracker::new(GcWheel::new()));
        let policy = KiroSmallRequestBurstPolicy::default();
        let large = tracker.request("key".into());
        assert!(large.observe_success(&policy, 3001).is_none());
        assert!(large.observe_success(&policy, 100).is_none());
        for count in 1..=10 {
            let request = tracker.request("key".into());
            let first = request.observe_success(&policy, 3000).expect("small input");
            assert_eq!(first.recent_small_requests, count);
            assert_eq!(first.triggered, count >= 5);
            assert_eq!(
                request
                    .observe_success(&policy, 100)
                    .expect("small request observation")
                    .recent_small_requests,
                count
            );
        }
        let disabled = KiroSmallRequestBurstPolicy {
            enabled: false,
            ..policy
        };
        assert!(tracker
            .request("key".into())
            .observe_success(&disabled, 100)
            .is_none());
    }

    #[test]
    fn concurrent_burst_requests_trigger_exactly_at_the_threshold() {
        let tracker = Arc::new(BurstTracker::new(GcWheel::new()));
        let barrier = Arc::new(std::sync::Barrier::new(10));
        let threads: Vec<_> = (0..10)
            .map(|_| {
                let tracker = tracker.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    tracker
                        .request("key".into())
                        .observe_success(&KiroSmallRequestBurstPolicy::default(), 100)
                        .expect("small request observation")
                        .triggered
                })
            })
            .collect();
        assert_eq!(
            threads
                .into_iter()
                .map(|thread| thread.join().expect("counter thread"))
                .filter(|triggered| *triggered)
                .count(),
            6
        );
    }
}
