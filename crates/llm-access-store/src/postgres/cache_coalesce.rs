//! In-process singleflight for request-cache rebuilds.
//!
//! After a dispatch-generation bump, many concurrent requests miss the same
//! Valkey entries at once. The first waiter rebuilds from Postgres and writes
//! the cache; the rest share that result instead of repeating the same queries
//! and writes.
//!
//! Waiters that fail or exceed the wait timeout do not take over the rebuild.
//! Callers turn those join errors into the cheap SQL fallback of at most ten
//! schedulable accounts.

use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::sync::watch;

const COALESCE_WAIT_TIMEOUT: Duration = Duration::from_secs(2);

/// Shared rebuild result plus whether this caller waited for another task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Coalesced<T> {
    pub value: T,
    pub joined: bool,
}

/// Account-view fill shared across coalesced waiters.
#[derive(Debug, Clone)]
pub(super) struct CachedAccountViewFill<V> {
    pub views: Arc<BTreeMap<String, V>>,
    pub postgres_ms: i64,
    pub write_ms: i64,
}

/// Snapshot rebuild shared across coalesced waiters, with Postgres vs cache
/// write split so usage can attribute Valkey SET time separately.
#[derive(Debug, Clone)]
pub(super) struct CachedSnapshotFill<S> {
    pub snapshot: Option<S>,
    pub postgres_ms: i64,
    pub write_ms: i64,
}

/// Failure from a coalesced rebuild. Waiters never retry the full fill.
#[derive(Debug)]
pub(super) enum CoalesceError {
    /// Leader did not finish before the waiter timeout.
    WaitTimedOut,
    /// Leader failed or was cancelled.
    WaitFailed,
    /// This caller was the leader and the rebuild itself failed.
    Rebuild(anyhow::Error),
}

impl CoalesceError {
    pub(super) fn snapshot_reason(&self) -> &'static str {
        match self {
            Self::WaitTimedOut => "snapshot_wait_timeout",
            Self::WaitFailed => "snapshot_wait_failed",
            Self::Rebuild(_) => "snapshot_rebuild_failed",
        }
    }

    pub(super) fn account_view_reason(&self) -> &'static str {
        match self {
            Self::WaitTimedOut => "account_view_wait_timeout",
            Self::WaitFailed => "account_view_wait_failed",
            Self::Rebuild(_) => "account_view_rebuild_failed",
        }
    }
}

impl std::fmt::Display for CoalesceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::WaitTimedOut => write!(f, "request cache rebuild wait timed out"),
            Self::WaitFailed => write!(f, "request cache rebuild failed"),
            Self::Rebuild(err) => write!(f, "{err:#}"),
        }
    }
}

impl From<CoalesceError> for anyhow::Error {
    fn from(err: CoalesceError) -> Self {
        match err {
            CoalesceError::Rebuild(err) => err,
            other => anyhow::anyhow!("{other}"),
        }
    }
}

/// Coalesces concurrent async work for the same key into one factory call.
pub(super) struct Singleflight<T> {
    inflight: InflightState<T>,
    wait_timeout: Duration,
}

impl<T> Clone for Singleflight<T> {
    fn clone(&self) -> Self {
        Self {
            inflight: Arc::clone(&self.inflight),
            wait_timeout: self.wait_timeout,
        }
    }
}

type SharedOutcome<T> = Arc<Result<T, String>>;
type InflightMap<T> = HashMap<String, watch::Receiver<Option<SharedOutcome<T>>>>;
type InflightState<T> = Arc<Mutex<InflightMap<T>>>;

impl<T> Singleflight<T>
where
    T: Clone + Send + Sync,
{
    pub(super) fn new() -> Self {
        Self::with_wait_timeout(COALESCE_WAIT_TIMEOUT)
    }

    fn with_wait_timeout(wait_timeout: Duration) -> Self {
        Self {
            inflight: Arc::new(Mutex::new(HashMap::new())),
            wait_timeout,
        }
    }

    pub(super) async fn run<F, Fut>(
        &self,
        key: String,
        factory: F,
    ) -> Result<Coalesced<T>, CoalesceError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        match self.begin(&key) {
            FlightStart::Ready(value) => Ok(Coalesced {
                value,
                joined: true,
            }),
            FlightStart::CompletedFailed => Err(CoalesceError::WaitFailed),
            FlightStart::Lead(tx) => self.lead(key, tx, factory).await,
            FlightStart::Wait(rx) => match wait_for_outcome_timed(rx, self.wait_timeout).await {
                WaitResult::Ready(value) => Ok(Coalesced {
                    value,
                    joined: true,
                }),
                WaitResult::Failed => Err(CoalesceError::WaitFailed),
                WaitResult::TimedOut => Err(CoalesceError::WaitTimedOut),
            },
        }
    }

    async fn lead<F, Fut>(
        &self,
        key: String,
        tx: watch::Sender<Option<SharedOutcome<T>>>,
        factory: F,
    ) -> Result<Coalesced<T>, CoalesceError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        let mut guard = LeaderGuard {
            inflight: Arc::clone(&self.inflight),
            key,
            tx: Some(tx),
        };
        let result = factory().await;
        let shared = Arc::new(result.as_ref().map(T::clone).map_err(format_rebuild_error));
        if let Some(tx) = guard.tx.take() {
            let _ = tx.send(Some(shared));
            self.lock_map().remove(&guard.key);
        }
        drop(guard);
        result
            .map(|value| Coalesced {
                value,
                joined: false,
            })
            .map_err(CoalesceError::Rebuild)
    }

    fn begin(&self, key: &str) -> FlightStart<T> {
        let mut map = self.lock_map();
        if let Some(rx) = map.get(key).cloned() {
            let current = rx.borrow().clone();
            match current {
                Some(outcome) => match outcome.as_ref() {
                    Ok(value) => return FlightStart::Ready(value.clone()),
                    Err(_) => return FlightStart::CompletedFailed,
                },
                None => return FlightStart::Wait(rx),
            }
        }
        let (tx, rx) = watch::channel(None);
        map.insert(key.to_string(), rx);
        FlightStart::Lead(tx)
    }

    fn lock_map(&self) -> std::sync::MutexGuard<'_, InflightMap<T>> {
        self.inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

enum FlightStart<T> {
    Ready(T),
    CompletedFailed,
    Wait(watch::Receiver<Option<SharedOutcome<T>>>),
    Lead(watch::Sender<Option<SharedOutcome<T>>>),
}

enum WaitResult<T> {
    Ready(T),
    Failed,
    TimedOut,
}

struct LeaderGuard<T> {
    inflight: InflightState<T>,
    key: String,
    tx: Option<watch::Sender<Option<SharedOutcome<T>>>>,
}

impl<T> Drop for LeaderGuard<T> {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(Arc::new(Err("request cache rebuild cancelled".to_string()))));
            self.inflight
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&self.key);
        }
    }
}

fn format_rebuild_error(err: &anyhow::Error) -> String {
    format!("{err:#}")
}

async fn wait_for_outcome_timed<T: Clone>(
    rx: watch::Receiver<Option<SharedOutcome<T>>>,
    wait_timeout: Duration,
) -> WaitResult<T> {
    match tokio::time::timeout(wait_timeout, wait_for_outcome(rx)).await {
        Ok(Ok(value)) => WaitResult::Ready(value),
        Ok(Err(_)) => WaitResult::Failed,
        Err(_) => WaitResult::TimedOut,
    }
}

async fn wait_for_outcome<T: Clone>(
    mut rx: watch::Receiver<Option<SharedOutcome<T>>>,
) -> anyhow::Result<T> {
    loop {
        {
            let borrowed = rx.borrow();
            if let Some(outcome) = borrowed.as_ref() {
                return match outcome.as_ref() {
                    Ok(value) => Ok(value.clone()),
                    Err(err) => anyhow::bail!("{err}"),
                };
            }
        }
        rx.changed()
            .await
            .map_err(|_| anyhow::anyhow!("request cache rebuild cancelled"))?;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    use super::{CoalesceError, Singleflight};

    #[tokio::test]
    async fn concurrent_callers_share_one_factory_execution() {
        let flight = Arc::new(Singleflight::<usize>::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..24 {
            let flight = Arc::clone(&flight);
            let calls = Arc::clone(&calls);
            tasks.push(tokio::spawn(async move {
                flight
                    .run("same".to_string(), || {
                        let calls = Arc::clone(&calls);
                        async move {
                            calls.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
                            Ok(7_usize)
                        }
                    })
                    .await
            }));
        }

        let mut leader_count = 0;
        let mut waiter_count = 0;
        for task in tasks {
            let coalesced = task.await.expect("join").expect("singleflight");
            assert_eq!(coalesced.value, 7);
            if coalesced.joined {
                waiter_count += 1;
            } else {
                leader_count += 1;
            }
        }

        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(leader_count, 1);
        assert_eq!(waiter_count, 23);
    }

    #[tokio::test]
    async fn later_call_after_success_starts_a_new_flight() {
        let flight = Singleflight::<u8>::new();
        let first = flight
            .run("again".to_string(), || async { Ok(1_u8) })
            .await
            .expect("first");
        let second = flight
            .run("again".to_string(), || async { Ok(2_u8) })
            .await
            .expect("second");
        assert!(!first.joined);
        assert!(!second.joined);
        assert_eq!(first.value, 1);
        assert_eq!(second.value, 2);
    }

    #[tokio::test]
    async fn later_call_after_failure_retries_the_factory() {
        let flight = Singleflight::<u8>::new();
        let first = flight
            .run("retry".to_string(), || async { anyhow::bail!("first failed") })
            .await;
        assert!(matches!(first, Err(CoalesceError::Rebuild(_))));
        let second = flight
            .run("retry".to_string(), || async { Ok(9_u8) })
            .await
            .expect("retry after failure");
        assert!(!second.joined);
        assert_eq!(second.value, 9);
    }

    #[tokio::test]
    async fn waiters_do_not_retry_full_rebuild_after_leader_error() {
        let flight = Arc::new(Singleflight::<u8>::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let flight = Arc::clone(&flight);
            let calls = Arc::clone(&calls);
            tasks.push(tokio::spawn(async move {
                flight
                    .run("err".to_string(), || {
                        let calls = Arc::clone(&calls);
                        async move {
                            calls.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                            anyhow::bail!("rebuild failed")
                        }
                    })
                    .await
            }));
        }

        let mut leader_errors = 0;
        let mut wait_failed = 0;
        for task in tasks {
            match task.await.expect("join") {
                Err(CoalesceError::Rebuild(err)) => {
                    assert!(err.to_string().contains("rebuild failed"));
                    leader_errors += 1;
                },
                Err(CoalesceError::WaitFailed) => wait_failed += 1,
                other => panic!("unexpected coalesce result: {other:?}"),
            }
        }

        assert_eq!(leader_errors, 1);
        assert_eq!(wait_failed, 7);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn waiters_time_out_without_starting_another_rebuild() {
        let flight =
            Arc::new(Singleflight::<u8>::with_wait_timeout(std::time::Duration::from_millis(30)));
        let calls = Arc::new(AtomicUsize::new(0));
        let leader_flight = Arc::clone(&flight);
        let leader_calls = Arc::clone(&calls);
        let leader = tokio::spawn(async move {
            leader_flight
                .run("slow".to_string(), || {
                    let calls = Arc::clone(&leader_calls);
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                        Ok(1_u8)
                    }
                })
                .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;

        let mut waiters = Vec::new();
        for _ in 0..8 {
            let flight = Arc::clone(&flight);
            let calls = Arc::clone(&calls);
            waiters.push(tokio::spawn(async move {
                flight
                    .run("slow".to_string(), || {
                        let calls = Arc::clone(&calls);
                        async move {
                            calls.fetch_add(1, Ordering::SeqCst);
                            Ok(2_u8)
                        }
                    })
                    .await
            }));
        }

        for waiter in waiters {
            let err = waiter.await.expect("join").expect_err("waiter timed out");
            assert!(matches!(err, CoalesceError::WaitTimedOut));
        }
        let leader_result = leader.await.expect("leader join").expect("leader finished");
        assert_eq!(leader_result.value, 1);
        assert!(!leader_result.joined);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
