//! In-process singleflight for request-cache rebuilds.
//!
//! After a dispatch-generation bump, many concurrent requests miss the same
//! Valkey entries at once. The first waiter rebuilds from Postgres and writes
//! the cache; the rest share that result instead of repeating the same queries
//! and writes.

use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    sync::{Arc, Mutex},
};

use tokio::sync::watch;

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

/// Coalesces concurrent async work for the same key into one factory call.
pub(super) struct Singleflight<T> {
    inflight: InflightState<T>,
}

impl<T> Clone for Singleflight<T> {
    fn clone(&self) -> Self {
        Self {
            inflight: Arc::clone(&self.inflight),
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
        Self {
            inflight: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub(super) async fn run<F, Fut>(&self, key: String, factory: F) -> anyhow::Result<Coalesced<T>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        match self.begin(&key) {
            FlightStart::Wait(rx) => wait_for_outcome(rx).await.map(|value| Coalesced {
                value,
                joined: true,
            }),
            FlightStart::Lead(tx) => {
                let mut guard = LeaderGuard {
                    inflight: Arc::clone(&self.inflight),
                    key: key.clone(),
                    tx: Some(tx),
                };
                let result = factory().await;
                let shared = Arc::new(result.as_ref().map(T::clone).map_err(format_rebuild_error));
                if let Some(tx) = guard.tx.take() {
                    let _ = tx.send(Some(shared));
                }
                drop(guard);
                result.map(|value| Coalesced {
                    value,
                    joined: false,
                })
            },
        }
    }

    fn begin(&self, key: &str) -> FlightStart<T> {
        let mut map = self.lock_map();
        if let Some(rx) = map.get(key).cloned() {
            return FlightStart::Wait(rx);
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
    Wait(watch::Receiver<Option<SharedOutcome<T>>>),
    Lead(watch::Sender<Option<SharedOutcome<T>>>),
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
        }
        self.inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.key);
    }
}

fn format_rebuild_error(err: &anyhow::Error) -> String {
    format!("{err:#}")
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

    use super::Singleflight;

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
    async fn later_call_after_completion_runs_factory_again() {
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
    async fn factory_error_is_shared_then_retryable() {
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
        for task in tasks {
            let err = task.await.expect("join").expect_err("shared error");
            assert!(err.to_string().contains("rebuild failed"));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let recovered = flight
            .run("err".to_string(), || async { Ok(9_u8) })
            .await
            .expect("retry after error");
        assert!(!recovered.joined);
        assert_eq!(recovered.value, 9);
    }
}
