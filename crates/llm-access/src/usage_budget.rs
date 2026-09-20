//! Shared byte accounting for queued, batched and currently-writing usage.
use std::sync::{Arc, Condvar, Mutex};

use tokio::sync::Notify;

#[derive(Default)]
struct State {
    bytes: usize,
    closed: bool,
}

#[derive(Default)]
pub(crate) struct UsageBudget {
    state: Mutex<State>,
    changed: Condvar,
    available: Notify,
    pub(crate) flush: Notify,
}

pub(crate) struct UsageBytes {
    budget: Arc<UsageBudget>,
    bytes: usize,
}

impl UsageBudget {
    fn take(
        self: &Arc<Self>,
        state: &mut State,
        bytes: usize,
        limit: usize,
    ) -> anyhow::Result<Option<UsageBytes>> {
        anyhow::ensure!(!state.closed, "usage writer has stopped");
        // An oversized event is admitted alone and forces a flush. Valid
        // diagnostics must not be dropped merely for crossing the threshold.
        if state.bytes == 0 || state.bytes.saturating_add(bytes) <= limit {
            state.bytes = state.bytes.saturating_add(bytes);
            Ok(Some(UsageBytes {
                budget: self.clone(),
                bytes,
            }))
        } else {
            self.flush.notify_one();
            Ok(None)
        }
    }

    pub(crate) async fn acquire(
        self: &Arc<Self>,
        bytes: usize,
        limit: usize,
    ) -> anyhow::Result<UsageBytes> {
        loop {
            let available = self.available.notified();
            tokio::pin!(available);
            available.as_mut().enable();
            if let Some(permit) =
                self.take(&mut self.state.lock().expect("usage budget"), bytes, limit)?
            {
                return Ok(permit);
            }
            available.await;
        }
    }

    /// Drop-based managed completion has no async caller. Its bounded wait
    /// depends only on the dedicated local writer, never a remote database.
    pub(crate) fn acquire_blocking(
        self: &Arc<Self>,
        bytes: usize,
        limit: usize,
    ) -> anyhow::Result<UsageBytes> {
        let mut state = self.state.lock().expect("usage budget");
        loop {
            if let Some(permit) = self.take(&mut state, bytes, limit)? {
                return Ok(permit);
            }
            state = self.changed.wait(state).expect("usage budget");
        }
    }

    pub(crate) fn close(&self) {
        self.state.lock().expect("usage budget").closed = true;
        self.changed.notify_all();
        self.available.notify_waiters();
    }

    pub(crate) fn used(&self) -> usize {
        self.state.lock().expect("usage budget").bytes
    }
}

impl Drop for UsageBytes {
    fn drop(&mut self) {
        let mut state = self.budget.state.lock().expect("usage budget");
        state.bytes = state.bytes.saturating_sub(self.bytes);
        drop(state);
        self.budget.changed.notify_all();
        self.budget.available.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn oversized_record_is_exclusive_and_close_wakes_waiters() {
        let budget = Arc::new(UsageBudget::default());
        let oversized = budget.acquire(200, 100).await.expect("oversized record");
        assert_eq!(budget.used(), 200);
        assert!(tokio::time::timeout(Duration::from_millis(20), budget.acquire(1, 100))
            .await
            .is_err());
        let sync_budget = budget.clone();
        let sync_waiter = std::thread::spawn(move || sync_budget.acquire_blocking(1, 100).is_err());
        budget.close();
        assert!(sync_waiter.join().expect("waiter"));
        assert!(budget.acquire(1, 100).await.is_err());
        drop(oversized);
        assert_eq!(budget.used(), 0);
    }
}
