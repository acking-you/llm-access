//! Bound producers before they can retain request bodies or detached usage
//! tasks.
//!
//! The journal byte budget bounds accepted records. This separate admission
//! covers active requests and records still waiting for that budget. Admission
//! never queues a body: saturation is rejected before reading it. Completion
//! growth is charged immediately; already-running requests may exceed the
//! threshold, but no new producer enters until those leases are released.
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};

use llm_access_core::store::UsageRequestLease;
use tokio::sync::Notify;

const MIN_REQUEST_RESERVATION: usize = 256 * 1024;
const DEFAULT_MAX_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_MAX_REQUESTS: usize = 32;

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

#[derive(Debug, Default)]
pub(crate) struct UsageAdmission {
    state: Mutex<State>,
    idle: Notify,
}

#[derive(Debug)]
struct Lease {
    admission: Arc<UsageAdmission>,
    bytes: AtomicUsize,
}

impl UsageAdmission {
    pub(crate) fn from_env() -> anyhow::Result<Self> {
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
        Ok(Self {
            state: Mutex::new(State {
                limits: Limits {
                    bytes: read("LLM_ACCESS_USAGE_PRODUCER_MAX_BYTES", DEFAULT_MAX_BYTES)?,
                    requests: read("LLM_ACCESS_USAGE_PRODUCER_MAX_REQUESTS", DEFAULT_MAX_REQUESTS)?,
                },
                ..Default::default()
            }),
            idle: Notify::new(),
        })
    }
    #[cfg(test)]
    pub(crate) fn set_test_limits(&self, bytes: usize, requests: usize) {
        self.state.lock().expect("usage admission").limits = Limits {
            bytes,
            requests,
        };
    }
    pub(crate) fn reserve(
        self: &Arc<Self>,
        body_bytes: usize,
    ) -> anyhow::Result<Arc<dyn UsageRequestLease>> {
        // Raw input and the two possible adapted request views. A minimum also
        // bounds tiny requests and their pending completion task count.
        let bytes = body_bytes.saturating_mul(3).max(MIN_REQUEST_RESERVATION);
        let mut state = self.state.lock().expect("usage admission");
        anyhow::ensure!(!state.closed, "usage journal is shutting down");
        anyhow::ensure!(
            state.requests == 0
                || (state.requests < state.limits.requests
                    && state.bytes.saturating_add(bytes) <= state.limits.bytes),
            "usage journal capacity is occupied; retry after pending records are written"
        );
        state.requests += 1;
        state.bytes = state.bytes.saturating_add(bytes);
        Ok(Arc::new(Lease {
            admission: self.clone(),
            bytes: AtomicUsize::new(bytes),
        }))
    }

    pub(crate) fn under_pressure(&self) -> bool {
        let state = self.state.lock().expect("usage admission");
        state.requests >= state.limits.requests
            || state.bytes.saturating_add(MIN_REQUEST_RESERVATION) > state.limits.bytes
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.state.lock().expect("usage admission").closed
    }
    pub(crate) fn close(&self) {
        self.state.lock().expect("usage admission").closed = true;
    }
    pub(crate) async fn wait_idle(&self) {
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
pub(crate) fn request_body_bytes(request: &axum::extract::Request) -> usize {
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
        let lease = admission
            .reserve(request_body_bytes(&request))
            .expect("one oversized request");
        assert!(admission.reserve(0).is_err());
        drop(lease);
        assert!(admission.reserve(0).is_ok());
    }
}
