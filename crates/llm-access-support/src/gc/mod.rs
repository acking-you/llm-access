//! Shared Arc retention: one wheel drops expired references; resource Drop does
//! the cleanup. [`GcMap`] is the reusable Weak index for each resource type.
//!
//! A resource lives in one allocation. Renewing upgrades its Weak reference and
//! puts the same Arc in another wheel slot. There are no separate timer
//! objects, callbacks, cleanup queues, or per-map background tasks.

mod map;
#[cfg(test)]
mod tests;
mod wheel;

use std::{
    any::Any,
    sync::{Arc, Weak},
    time::Duration,
};

pub use map::{GcMap, GcRef, GcRefMut};
use parking_lot::Mutex;
use tokio::time::Instant;
use wheel::TimingWheel;

/// The service's single shared retention wheel. Pass the same Arc to all maps.
/// A wheel bucket owns references to arbitrary resource types directly.
pub struct GcWheel {
    origin: Instant,
    wheel: Mutex<TimingWheel<dyn Any + Send + Sync>>,
    started: std::sync::atomic::AtomicBool,
}

impl GcWheel {
    /// Create the service-wide wheel and start its one driver when in Tokio.
    /// Synchronous construction defers startup until the first retention call.
    pub fn new() -> Arc<Self> {
        let gc = Arc::new(Self {
            origin: Instant::now(),
            wheel: Mutex::new(TimingWheel::new(u64::MAX, 64)),
            started: std::sync::atomic::AtomicBool::new(false),
        });
        gc.start();
        gc
    }

    fn start(self: &Arc<Self>) {
        use std::sync::atomic::Ordering;
        if self.started.load(Ordering::Acquire) {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else { return };
        if !self.started.swap(true, Ordering::AcqRel) {
            handle.spawn(Self::drive(Arc::downgrade(self), self.origin));
        }
    }

    /// Keep this exact Arc until the deadline. Renewal adds another reference,
    /// so earlier slots drain naturally without looking up or removing entries.
    /// Deadlines round up to whole seconds. Already queued references are never
    /// cancelled or shortened. Resource destructors must not panic or block.
    pub fn retain_until<T: Any + Send + Sync>(self: &Arc<Self>, value: Arc<T>, deadline: Instant) {
        self.retain_tick(value, self.deadline_tick(deadline));
    }

    fn retain_tick<T: Any + Send + Sync>(self: &Arc<Self>, value: Arc<T>, target: u64) {
        self.start();
        let mut wheel = self.wheel.lock();
        let delay = target.saturating_sub(wheel.ticks);
        if delay == 0 {
            // Resource Drop may use another map or the wheel. Never run it
            // under the wheel lock, including already elapsed deadlines.
            drop(wheel);
            drop(value);
        } else {
            wheel.schedule(delay, value);
        }
    }

    fn deadline_tick(&self, deadline: Instant) -> u64 {
        let duration = deadline.saturating_duration_since(self.origin);
        duration
            .as_secs()
            .saturating_add(u64::from(duration.subsec_nanos() > 0))
    }

    async fn drive(gc: Weak<Self>, origin: Instant) {
        let mut interval =
            tokio::time::interval_at(origin + Duration::from_secs(1), Duration::from_secs(1));
        let mut expired = Vec::new();
        loop {
            interval.tick().await;
            let Some(owner) = gc.upgrade() else { break };
            owner.wheel.lock().tick(&mut expired);
            drop(owner);
            // Reuse one drain buffer. Only Arc release happens here: the
            // resource's own destructor handles its value and Weak index.
            expired.clear();
        }
    }
}
