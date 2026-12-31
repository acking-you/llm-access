//! Local reservations for active client conversations. Account rate and
//! concurrency admission still apply to every individual request.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use serde::Serialize;

/// Snapshot taken under the same lock as admission. Does not contain IDs.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct SessionLoad {
    /// Active or still reserved conversation slots.
    pub occupied: usize,
    /// Distinct conversations with at least one in-flight lease.
    pub running: usize,
    /// Maximum distinct conversations per account.
    pub limit: usize,
    /// Idle retention after the last admitted response.
    pub idle_seconds: u64,
}

#[derive(Debug)]
struct Slot {
    root: Arc<str>,
    active: usize,
    last_success: Option<Instant>,
}

impl Slot {
    fn live(&self, now: Instant, idle: Duration) -> bool {
        self.active > 0
            || self
                .last_success
                .is_some_and(|at| now.saturating_duration_since(at) < idle)
    }
}

#[derive(Debug)]
pub(super) struct Pool {
    slots: HashMap<String, Vec<Slot>>,
    limit: usize,
    idle: Duration,
    last_sweep: Instant,
}

#[derive(Debug)]
pub(super) struct Reservation {
    root: Arc<str>,
    pub(super) load: SessionLoad,
    pub(super) reused: bool,
    pub(super) established: bool,
}

impl Pool {
    pub(super) fn new(limit: usize, seconds: u64) -> Self {
        Self {
            slots: HashMap::new(),
            limit: limit.clamp(1, 1024),
            idle: Duration::from_secs(seconds.clamp(1, 3600)),
            last_sweep: Instant::now(),
        }
    }

    fn sweep(&mut self, now: Instant) {
        if now.saturating_duration_since(self.last_sweep) >= self.idle {
            self.slots.retain(|_, slots| {
                slots.retain(|s| s.live(now, self.idle));
                !slots.is_empty()
            });
            self.last_sweep = now;
        }
    }

    pub(super) fn load(&self, account: &str, now: Instant) -> SessionLoad {
        let mut load = SessionLoad {
            occupied: 0,
            running: 0,
            limit: self.limit,
            idle_seconds: self.idle.as_secs(),
        };
        for slot in self.slots.get(account).into_iter().flatten() {
            if slot.live(now, self.idle) {
                load.occupied += 1;
                load.running += usize::from(slot.active > 0);
            }
        }
        load
    }

    pub(super) fn full_for(&self, account: &str, root: &str, now: Instant) -> bool {
        let Some(slots) = self.slots.get(account) else {
            return false;
        };
        slots.len() >= self.limit
            && slots
                .iter()
                .all(|s| s.root.as_ref() != root && s.live(now, self.idle))
    }

    pub(super) fn reserve(
        &mut self,
        account: &str,
        root: &str,
        now: Instant,
    ) -> Option<Reservation> {
        self.sweep(now);
        let slots = self.slots.entry(account.to_owned()).or_default();
        slots.retain(|s| s.live(now, self.idle));
        let (root, reused) = if let Some(slot) = slots.iter_mut().find(|s| &*s.root == root) {
            slot.active += 1;
            (slot.root.clone(), true)
        } else {
            if slots.len() >= self.limit {
                return None;
            }
            let root: Arc<str> = Arc::from(root);
            slots.push(Slot {
                root: root.clone(),
                active: 1,
                last_success: None,
            });
            (root, false)
        };
        Some(Reservation {
            root,
            reused,
            established: false,
            load: self.load(account, now),
        })
    }

    pub(super) fn release(&mut self, account: &str, reservation: &Reservation, now: Instant) {
        let Some(slots) = self.slots.get_mut(account) else { return };
        if let Some(slot) = slots.iter_mut().find(|s| s.root == reservation.root) {
            slot.active = slot.active.saturating_sub(1);
            if reservation.established {
                slot.last_success = Some(now);
            }
        }
        slots.retain(|s| s.live(now, self.idle));
        if slots.is_empty() {
            self.slots.remove(account);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn three_slots_are_atomic_and_cancelled_work_never_leaves_a_reservation() {
        let scheduler = super::super::KiroRequestScheduler::new();
        let mut jobs = tokio::task::JoinSet::new();
        for i in 0..40 {
            let s = scheduler.clone();
            jobs.spawn(async move {
                s.try_acquire_for_session("acct", 100, 0, Instant::now(), Some(&format!("key-{i}")))
            });
        }
        let mut leases = Vec::new();
        while let Some(job) = jobs.join_next().await {
            match job.expect("task") {
                Ok(lease) => leases.push(lease),
                Err(error) => assert_eq!(error.reason, "session_pool_full"),
            }
        }
        assert_eq!(leases.len(), 3);
        assert_eq!(scheduler.session_load("acct").running, 3);
        let extra = scheduler
            .try_acquire_for_session(
                "acct",
                5,
                0,
                Instant::now(),
                Some(&leases[0].session.as_ref().expect("first reservation").root),
            )
            .expect("parallel same root");
        assert_eq!(scheduler.session_load("acct").occupied, 3);
        let admin = scheduler
            .try_acquire("acct", 5, 0, Instant::now())
            .expect("ordinary permit");
        assert_eq!(
            scheduler
                .try_acquire("acct", 5, 0, Instant::now())
                .expect_err("bound")
                .reason,
            "local_concurrency_limit"
        );
        drop((leases, admin, extra));
        assert_eq!(scheduler.session_load("acct").occupied, 0);
        assert_eq!(scheduler.load_snapshots(["acct"])[0].0, 0);
    }

    #[test]
    fn idle_deadline_is_from_release_active_and_unsent_requests_do_not_leak() {
        let mut pool = Pool::new(1, 60);
        let base = Instant::now();
        let at = |seconds| base + Duration::from_secs(seconds);
        let mut a = pool.reserve("one", "A", at(0)).expect("first");
        let mut b = pool.reserve("one", "A", at(1)).expect("reuse");
        assert!(b.reused);
        assert_eq!(b.load.occupied, 1);
        a.established = true;
        pool.release("one", &a, at(2));
        assert!(pool.reserve("one", "B", at(90)).is_none());
        b.established = true;
        pool.release("one", &b, at(91));
        let cancelled = pool.reserve("one", "A", at(120)).expect("idle hit");
        pool.release("one", &cancelled, at(130));
        assert!(pool.reserve("one", "B", at(150)).is_none());
        let unsent = pool
            .reserve("one", "B", at(151))
            .expect("expires at sixty seconds");
        assert!(!unsent.reused);
        pool.release("one", &unsent, at(152));
        assert_eq!(pool.load("one", at(152)).occupied, 0);
    }
}
