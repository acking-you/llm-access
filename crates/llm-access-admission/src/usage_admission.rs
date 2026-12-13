//! Bound producers before they can retain request bodies or detached usage
//! tasks.
//!
//! The journal byte budget bounds accepted records. This separate admission
//! covers active requests and records still waiting for that budget. Admission
//! never reads a body while waiting for capacity. Completion
//! growth is charged immediately; already-running requests may exceed the
//! threshold, but no new producer enters until those leases are released.
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use llm_access_core::store::UsageRequestLease;
use tokio::sync::Notify;

const MIN_REQUEST_RESERVATION: usize = 256 * 1024;
const DEFAULT_MAX_BYTES: usize = 256 * 1024 * 1024;
// This includes streaming requests until their usage has been written, not
// just handlers waiting for upstream headers. Keep the independent byte bound
// while allowing normal long-lived streams to coexist across providers.
const DEFAULT_MAX_REQUESTS: usize = 128;
const DEFAULT_WAIT_MS: usize = 10_000;

#[derive(Debug, Clone, Copy)]
struct Limits {
    bytes: usize,
    requests: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            bytes: DEFAULT_MAX_BYTES,
            requests: DEFAULT_MAX_REQUESTS,
        }
    }
}

#[derive(Debug, Default)]
struct State {
    bytes: usize,
    requests: usize,
    closed: bool,
    limits: Limits,
}

#[derive(Debug)]
/// Bounded producer pool shared across request handlers.
pub struct UsageAdmission {
    state: Mutex<State>,
    idle: Notify,
    wait_timeout: Duration,
}

impl Default for UsageAdmission {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::default()),
            idle: Notify::new(),
            wait_timeout: Duration::from_millis(DEFAULT_WAIT_MS as u64),
        }
    }
}

#[derive(Debug)]
struct Lease {
    admission: Arc<UsageAdmission>,
    bytes: AtomicUsize,
}

impl UsageAdmission {
    /// Read and validate per-process admission limits.
    pub fn from_env() -> anyhow::Result<Self> {
        let read = |name: &str, default: usize| -> anyhow::Result<usize> {
            match std::env::var(name) {
                Ok(value) => {
                    let limit: usize = value.parse()?;
                    anyhow::ensure!(limit > 0, "{name} must be positive");
                    Ok(limit)
                },
                Err(std::env::VarError::NotPresent) => Ok(default),
                Err(error) => Err(error.into()),
            }
        };
        let wait_timeout = Duration::from_millis(read(
            "LLM_ACCESS_USAGE_PRODUCER_WAIT_MS",
            DEFAULT_WAIT_MS,
        )? as u64);
        anyhow::ensure!(
            tokio::time::Instant::now()
                .checked_add(wait_timeout)
                .is_some(),
            "LLM_ACCESS_USAGE_PRODUCER_WAIT_MS is too large"
        );
        let admission = Self {
            state: Mutex::new(State {
                limits: Limits {
                    bytes: read("LLM_ACCESS_USAGE_PRODUCER_MAX_BYTES", DEFAULT_MAX_BYTES)?,
                    requests: read("LLM_ACCESS_USAGE_PRODUCER_MAX_REQUESTS", DEFAULT_MAX_REQUESTS)?,
                },
                ..Default::default()
            }),
            idle: Notify::new(),
            wait_timeout,
        };
        let limits = admission.state.lock().expect("usage admission").limits;
        tracing::info!(
            max_requests = limits.requests,
            max_bytes = limits.bytes,
            wait_ms = wait_timeout.as_millis() as u64,
            "configured usage producer admission"
        );
        Ok(admission)
    }
    #[cfg(any(test, feature = "test-support"))]
    /// Override capacity for isolated pressure tests.
    pub fn set_test_limits(&self, bytes: usize, requests: usize) {
        self.state.lock().expect("usage admission").limits = Limits {
            bytes,
            requests,
        };
    }
    /// Claim space without waiting. Return an error if capacity is exhausted.
    pub fn reserve(
        self: &Arc<Self>,
        body_bytes: usize,
    ) -> anyhow::Result<Arc<dyn UsageRequestLease>> {
        self.try_reserve(body_bytes)?.ok_or_else(|| {
            anyhow::anyhow!(
                "usage producer capacity is occupied; retry after active requests finish or \
                 pending records are written"
            )
        })
    }

    fn try_reserve(
        self: &Arc<Self>,
        body_bytes: usize,
    ) -> anyhow::Result<Option<Arc<dyn UsageRequestLease>>> {
        // Raw input and the two possible adapted request views. A minimum also
        // bounds tiny requests and their pending completion task count.
        let bytes = body_bytes.saturating_mul(3).max(MIN_REQUEST_RESERVATION);
        let mut state = self.state.lock().expect("usage admission");
        anyhow::ensure!(!state.closed, "usage journal is shutting down");
        if state.requests != 0
            && (state.requests >= state.limits.requests
                || state.bytes.saturating_add(bytes) > state.limits.bytes)
        {
            return Ok(None);
        }
        state.requests += 1;
        state.bytes = state.bytes.saturating_add(bytes);
        Ok(Some(Arc::new(Lease {
            admission: self.clone(),
            bytes: AtomicUsize::new(bytes),
        })))
    }

    /// Wait for capacity while asking the consumer to flush pending work.
    pub async fn reserve_wait(
        self: &Arc<Self>,
        body_bytes: usize,
        flush: &Notify,
    ) -> anyhow::Result<Arc<dyn UsageRequestLease>> {
        let started = tokio::time::Instant::now();
        let deadline = started + self.wait_timeout;
        let mut waiting = false;
        loop {
            if waiting && tokio::time::Instant::now() >= deadline {
                break;
            }
            // Register before checking capacity so a concurrent release cannot
            // be lost between the capacity check and the await.
            let available = self.idle.notified();
            tokio::pin!(available);
            available.as_mut().enable();
            if let Some(lease) = self.try_reserve(body_bytes)? {
                if waiting {
                    tracing::info!(
                        wait_ms = started.elapsed().as_millis() as u64,
                        body_bytes,
                        "usage producer admitted after capacity wait"
                    );
                }
                return Ok(lease);
            }
            flush.notify_one();
            if !waiting {
                let state = self.state.lock().expect("usage admission");
                tracing::debug!(
                    body_bytes,
                    reserved_bytes = state.bytes,
                    reserved_requests = state.requests,
                    max_bytes = state.limits.bytes,
                    max_requests = state.limits.requests,
                    max_wait_ms = self.wait_timeout.as_millis() as u64,
                    "usage producer waiting for capacity; requested journal flush"
                );
                waiting = true;
            }
            if tokio::time::timeout_at(deadline, available).await.is_err() {
                break;
            }
        }
        let state = self.state.lock().expect("usage admission");
        let wait_ms = started.elapsed().as_millis() as u64;
        tracing::warn!(
            wait_ms,
            body_bytes,
            requested_reservation_bytes = body_bytes.saturating_mul(3).max(MIN_REQUEST_RESERVATION),
            reserved_bytes = state.bytes,
            reserved_requests = state.requests,
            max_bytes = state.limits.bytes,
            max_requests = state.limits.requests,
            "usage producer capacity wait timed out"
        );
        anyhow::bail!(
            "usage producer capacity wait timed out after {wait_ms} ms (reserved bytes: {}/{}, \
             requests: {}/{}); retry later",
            state.bytes,
            state.limits.bytes,
            state.requests,
            state.limits.requests,
        );
    }

    /// Check whether a new minimum reservation would exceed a limit.
    pub fn under_pressure(&self) -> bool {
        let state = self.state.lock().expect("usage admission");
        state.requests >= state.limits.requests
            || state.bytes.saturating_add(MIN_REQUEST_RESERVATION) > state.limits.bytes
    }

    /// Check whether shutdown has begun.
    pub fn is_closed(&self) -> bool {
        self.state.lock().expect("usage admission").closed
    }
    /// Stop accepting producers and wake shutdown waiters.
    pub fn close(&self) {
        self.state.lock().expect("usage admission").closed = true;
        self.idle.notify_waiters();
    }
    /// Wait for all outstanding producer leases to be released.
    pub async fn wait_idle(&self) {
        loop {
            let notified = self.idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.state.lock().expect("usage admission").requests == 0 {
                return;
            }
            notified.await;
        }
    }
}

impl UsageRequestLease for Lease {
    fn account_payload_bytes(&self, bytes: usize) {
        let previous = self.bytes.fetch_max(bytes, Ordering::AcqRel);
        if bytes > previous {
            let mut state = self.admission.state.lock().expect("usage admission");
            state.bytes = state.bytes.saturating_add(bytes - previous);
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut state = self.admission.state.lock().expect("usage admission");
        state.requests -= 1;
        state.bytes = state
            .bytes
            .saturating_sub(self.bytes.load(Ordering::Acquire));
        drop(state);
        self.admission.idle.notify_waiters();
    }
}

/// Unknown-length bodies must reserve their full read limit, not trust a
/// missing Content-Length as zero. This also covers chunked HTTP requests.
pub fn request_body_bytes(request: &axum::extract::Request) -> usize {
    use http_body::Body;
    const MAX_BODY: usize = 64 * 1024 * 1024;
    request
        .body()
        .size_hint()
        .upper()
        .and_then(|size| usize::try_from(size).ok())
        .unwrap_or(MAX_BODY)
        .min(MAX_BODY)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn default_capacity_admits_streaming_load_without_weakening_byte_bound() {
        let admission = Arc::new(UsageAdmission::default());
        let mut requests = Vec::new();
        for _ in 0..128 {
            requests.push(admission.reserve(128 * 1024).expect("stream reservation"));
        }
        assert!(admission.reserve(0).is_err(), "request count remains bounded");
        assert_eq!(admission.state.lock().expect("state").bytes, 48 * 1024 * 1024);
        assert_eq!(admission.state.lock().expect("state").limits.bytes, 256 * 1024 * 1024);
        drop(requests);
        admission.wait_idle().await;
        assert_eq!(admission.state.lock().expect("state").bytes, 0);
        assert!(admission.reserve(0).is_ok(), "completed streams release their slots");
    }
    #[tokio::test]
    async fn retained_completion_blocks_new_bodies_and_shutdown_waits_for_it() {
        let admission = Arc::new(UsageAdmission::default());
        admission.set_test_limits(2 * MIN_REQUEST_RESERVATION, 2);
        let first = admission.reserve(0).expect("admission fixture");
        let second = admission.reserve(0).expect("admission fixture");
        assert!(admission.reserve(0).is_err());
        first.account_payload_bytes(1024 * 1024);
        assert_eq!(
            admission.state.lock().expect("admission fixture").bytes,
            1024 * 1024 + MIN_REQUEST_RESERVATION
        );
        drop(second);
        assert!(admission.reserve(0).is_err());
        admission.close();
        assert!(tokio::time::timeout(std::time::Duration::from_millis(10), admission.wait_idle())
            .await
            .is_err());
        drop(first);
        admission.wait_idle().await;
        assert_eq!(admission.state.lock().expect("admission fixture").bytes, 0);
        assert!(admission.reserve(0).is_err());
    }
    #[test]
    fn admission_bounds_owned_payloads_before_their_allocation() {
        let admission = Arc::new(UsageAdmission::default());
        admission.set_test_limits(8 * 1024 * 1024, 32);
        let mut owners = Vec::new();
        for _ in 0..128 {
            if let Ok(lease) = admission.reserve(1024 * 1024) {
                owners.push((lease, vec![0x5a_u8; 1024 * 1024]));
            }
        }
        assert_eq!(owners.len(), 2);
        assert_eq!(owners.iter().map(|(_, bytes)| bytes.len()).sum::<usize>(), 2 * 1024 * 1024);
        drop(owners);
        assert_eq!(admission.state.lock().expect("admission fixture").bytes, 0);
        assert!(admission.reserve(1024 * 1024).is_ok());
    }

    #[test]
    fn unknown_length_body_reserves_capacity_without_polling_it() {
        let body = axum::body::Body::from_stream(futures_util::stream::poll_fn(
            |_| -> std::task::Poll<Option<Result<axum::body::Bytes, std::io::Error>>> {
                panic!("admission must not poll a request body")
            },
        ));
        let request = axum::http::Request::new(body);
        assert_eq!(request_body_bytes(&request), 64 * 1024 * 1024);
        let admission = Arc::new(UsageAdmission::default());
        admission.set_test_limits(64 * 1024 * 1024, 32);
        let lease = admission
            .reserve(request_body_bytes(&request))
            .expect("one oversized request");
        assert!(admission.reserve(0).is_err());
        drop(lease);
        assert!(admission.reserve(0).is_ok());
    }

    #[test]
    fn default_budget_allows_known_bodies_alongside_one_unknown_body() {
        let admission = Arc::new(UsageAdmission::default());
        assert_eq!(admission.state.lock().expect("state").limits.bytes, 256 * 1024 * 1024);
        assert_eq!(admission.wait_timeout, Duration::from_secs(10));
        let _unknown = admission.reserve(64 * 1024 * 1024).expect("unknown body");
        let _known = admission.reserve(3 * 1024 * 1024).expect("known body");
        assert!(admission.reserve(64 * 1024 * 1024).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn capacity_wait_flushes_and_resumes_for_both_byte_and_request_limits() {
        for (bytes, requests) in [(MIN_REQUEST_RESERVATION, 32), (1024 * 1024, 1)] {
            let admission = Arc::new(UsageAdmission::default());
            admission.set_test_limits(bytes, requests);
            let owner = admission.reserve(0).expect("owner");
            let flush = Arc::new(Notify::new());
            let waiter = {
                let admission = admission.clone();
                let flush = flush.clone();
                tokio::spawn(async move { admission.reserve_wait(0, &flush).await })
            };
            flush.notified().await;
            assert!(!waiter.is_finished());
            assert_eq!(admission.state.lock().expect("state").requests, 1);
            drop(owner);
            let next = waiter.await.expect("join").expect("capacity released");
            assert_eq!(admission.state.lock().expect("state").requests, 1);
            drop(next);
            assert_eq!(admission.state.lock().expect("state").requests, 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn capacity_wait_uses_one_configured_deadline_across_wakeups() {
        let admission = Arc::new(UsageAdmission {
            wait_timeout: Duration::from_millis(125),
            ..Default::default()
        });
        admission.set_test_limits(MIN_REQUEST_RESERVATION, 1);
        let owner = admission.reserve(0).expect("owner");
        let flush = Arc::new(Notify::new());
        let started = tokio::time::Instant::now();
        let waiter = {
            let admission = admission.clone();
            let flush = flush.clone();
            tokio::spawn(async move { admission.reserve_wait(0, &flush).await })
        };
        flush.notified().await;
        tokio::time::advance(Duration::from_millis(100)).await;
        admission.idle.notify_waiters();
        flush.notified().await;
        let error = waiter.await.expect("join").expect_err("still occupied");
        assert_eq!(started.elapsed(), Duration::from_millis(125));
        assert!(error.to_string().contains("timed out after 125 ms"));
        assert_eq!(admission.state.lock().expect("state").requests, 1);
        drop(owner);
        assert!(admission.reserve(0).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn capacity_released_after_deadline_does_not_admit_an_expired_waiter() {
        let admission = Arc::new(UsageAdmission::default());
        admission.set_test_limits(MIN_REQUEST_RESERVATION, 1);
        let owner = admission.reserve(0).expect("owner");
        let flush = Notify::new();
        let waiter = admission.reserve_wait(0, &flush);
        tokio::pin!(waiter);
        assert!(futures_util::poll!(waiter.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(10)).await;
        drop(owner);
        assert!(waiter
            .await
            .expect_err("deadline exceeded")
            .to_string()
            .contains("timed out"));
        assert_eq!(admission.state.lock().expect("state").requests, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_waiters_take_no_capacity_and_shutdown_wakes_pending_waiters() {
        let admission = Arc::new(UsageAdmission::default());
        admission.set_test_limits(MIN_REQUEST_RESERVATION, 1);
        let owner = admission.reserve(0).expect("owner");
        let flush = Arc::new(Notify::new());
        for cancel in [true, false] {
            let waiter = {
                let admission = admission.clone();
                let flush = flush.clone();
                tokio::spawn(async move { admission.reserve_wait(0, &flush).await })
            };
            flush.notified().await;
            if cancel {
                waiter.abort();
                assert!(waiter.await.expect_err("cancelled").is_cancelled());
            } else {
                admission.close();
                let error = waiter.await.expect("join").expect_err("closed");
                assert_eq!(error.to_string(), "usage journal is shutting down");
            }
            assert_eq!(admission.state.lock().expect("state").requests, 1);
        }
        drop(owner);
        admission.wait_idle().await;
    }
}
