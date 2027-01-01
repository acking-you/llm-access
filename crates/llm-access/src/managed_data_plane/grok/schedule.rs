//! Publish the deadlines of the existing two loops without another timer.
use std::{
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc,
    },
    time::Duration,
};

use serde::Serialize;

const OFF: i64 = -1;
const RUNNING: i64 = 0;

/// The inventory loop also handles disabled automatic-reset policies.
#[derive(Clone)]
pub struct RefreshSchedule {
    interval: Duration,
    inventory: Arc<AtomicI64>,
    policy: Arc<AtomicI64>,
}

#[derive(Serialize)]
pub(super) struct ScheduleView {
    pub(super) next_inventory_ms: Option<i64>,
    pub(super) inventory_interval_secs: u64,
    pub(super) next_policy_ms: Option<i64>,
    pub(super) policy_running: bool,
}

impl RefreshSchedule {
    /// Share the actual configured interval with the dashboard.
    pub fn new(interval: Duration) -> Self {
        Self {
            interval,
            inventory: Arc::new(AtomicI64::new(RUNNING)),
            policy: Arc::new(AtomicI64::new(OFF)),
        }
    }

    pub(super) fn snapshot(&self) -> ScheduleView {
        let inventory = self.inventory.load(Ordering::Relaxed);
        let policy = self.policy.load(Ordering::Relaxed);
        ScheduleView {
            next_inventory_ms: (inventory > 0).then_some(inventory),
            inventory_interval_secs: self.interval.as_secs(),
            next_policy_ms: (policy > 0).then_some(policy),
            policy_running: policy == RUNNING,
        }
    }

    /// If the optional policy task exits, stop advertising future checks.
    pub fn policy_lifetime(&self) -> impl Drop + Send + 'static {
        struct Guard(Arc<AtomicI64>);
        impl Drop for Guard {
            fn drop(&mut self) {
                self.0.store(OFF, Ordering::Relaxed);
            }
        }
        self.policy.store(RUNNING, Ordering::Relaxed);
        Guard(self.policy.clone())
    }

    /// Await the next full account maintenance pass.
    pub async fn wait_inventory(&self) {
        wait(&self.inventory, self.interval).await;
    }

    /// Await the next already-enabled low-allowance policy pass.
    pub async fn wait_policy(&self) {
        wait(&self.policy, Duration::from_secs(60)).await;
    }
}

async fn wait(cell: &AtomicI64, duration: Duration) {
    let delay = i64::try_from(duration.as_millis()).unwrap_or(i64::MAX);
    cell.store(crate::admin::now_ms().saturating_add(delay), Ordering::Relaxed);
    tokio::time::sleep(duration).await;
    cell.store(RUNNING, Ordering::Relaxed);
}
