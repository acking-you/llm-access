//! Global admission queue for Codex account capacity.
//!
//! When every eligible account is momentarily unable to start a request — its
//! concurrency slots are full, or its rolling RPM window is saturated — the
//! request waits here instead of being refused. The point is to spend latency
//! rather than return an error, while still protecting each upstream account
//! from absorbing a burst it would get throttled for.
//!
//! # Ordering
//!
//! Waiters take a monotonically increasing ticket. A claim round walks the
//! waiters in ticket order and hands each one an account from the
//! still-unclaimed set, where a waiter's eligible set is:
//!
//! - its session-affinity account only, while it is still inside its affinity
//!   grace window; or
//! - any available account permitted for this request, once grace expires (or
//!   without affinity). Account group/model eligibility is retained for each
//!   waiter.
//!
//! That single rule gives the three properties we need:
//!
//! - **Affinity is preserved.** A waiter bound to account A does not get handed
//!   account B — and lose its upstream prompt cache — while it still has a
//!   reasonable chance of getting A back.
//! - **No head-of-line blocking.** A waiter holding out for a busy account does
//!   not consume the account someone behind it could use, so the queue keeps
//!   draining past it.
//! - **No starvation.** Once a waiter's grace expires it is eligible for its
//!   full eligible pool, and because tickets increase only a finite number of
//!   waiters can ever precede it.
//!
//! The queue is intentionally in-process: it coordinates the capacity *this*
//! instance issues, matching how the concurrency limiter, RPM limiter, cooldown
//! table, and session-affinity map are all scoped.

use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use tokio::sync::Notify;

/// Admission limits used by the dispatcher and its FIFO tickets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CodexAdmissionPolicy {
    /// Total time a request may spend waiting for account capacity.
    pub max_wait: Duration,
    /// Maximum concurrent waiters. Arrivals beyond this are refused.
    pub max_depth: usize,
    /// How long a waiter holds out for its session-affinity account.
    pub affinity_grace: Duration,
}

impl CodexAdmissionPolicy {
    /// Whether queueing is enabled at all. A zero wait budget keeps the former
    /// behavior: refuse immediately instead of waiting.
    pub(super) fn is_enabled(&self) -> bool {
        !self.max_wait.is_zero() && self.max_depth > 0
    }
}

struct Waiter {
    eligible_accounts: Vec<String>,
    /// Session-affinity account this waiter would prefer to keep.
    preferred_account: Option<String>,
    /// When this waiter stops holding out for `preferred_account`.
    affinity_grace_until: Instant,
}

impl Waiter {
    /// Whether `account` is one this waiter would accept right now.
    fn accepts(&self, account: &str, now: Instant) -> bool {
        if !self
            .eligible_accounts
            .iter()
            .any(|eligible| eligible == account)
        {
            return false;
        }
        match self.preferred_account.as_deref() {
            Some(preferred) if now < self.affinity_grace_until => preferred == account,
            _ => true,
        }
    }

    /// Whether this waiter still restricts itself to its affinity account.
    fn is_affinity_bound(&self, now: Instant) -> bool {
        self.preferred_account.is_some() && now < self.affinity_grace_until
    }
}

#[derive(Default)]
struct QueueInner {
    next_seq: u64,
    waiters: BTreeMap<u64, Waiter>,
}

/// Process-local FIFO admission queue for Codex account capacity.
pub(super) struct CodexAdmissionQueue {
    /// Lock-free mirror of `inner.waiters.len()`.
    ///
    /// The uncontended path — capacity is available, nobody is waiting — must
    /// not pay for a mutex, so it tests this instead of locking. `inner` stays
    /// the source of truth; a stale read here is harmless, costing at most one
    /// request's worth of queue-vs-fast-path fairness.
    depth: AtomicUsize,
    inner: Mutex<QueueInner>,
    /// Woken whenever account capacity may have appeared, or whenever a waiter
    /// leaves (which can make a waiter behind it claimable).
    ///
    /// Shared with [`super::RequestLimiter`] so releasing a concurrency permit
    /// wakes the queue directly rather than leaving it to a timer.
    capacity_changed: Arc<Notify>,
}

impl CodexAdmissionQueue {
    /// Build a queue woken by `capacity_changed`.
    pub(super) fn with_capacity_signal(capacity_changed: Arc<Notify>) -> Self {
        Self {
            depth: AtomicUsize::new(0),
            inner: Mutex::new(QueueInner::default()),
            capacity_changed,
        }
    }
}

/// A waiter's place in the queue. Dropping it leaves the queue, so a client
/// disconnect (which drops the request future) frees the position immediately.
pub(super) struct CodexQueueTicket {
    queue: Arc<CodexAdmissionQueue>,
    seq: u64,
}

impl CodexQueueTicket {
    pub(super) fn seq(&self) -> u64 {
        self.seq
    }
}

impl Drop for CodexQueueTicket {
    fn drop(&mut self) {
        let departed = {
            let Ok(mut inner) = self.queue.inner.lock() else {
                return;
            };
            let departed = inner.waiters.remove(&self.seq).is_some();
            self.queue
                .depth
                .store(inner.waiters.len(), Ordering::Release);
            departed
        };
        if departed {
            // Waiters behind this one may now be first in line.
            self.queue.capacity_changed.notify_waiters();
        }
    }
}

impl CodexAdmissionQueue {
    /// Join the queue, or return `None` when it is already at `max_depth`.
    ///
    /// Refusing here is deliberate: admitting a request into a queue it cannot
    /// drain from before its deadline only converts a fast failure into a slow
    /// one, while pinning its buffered body for the whole wait.
    pub(super) fn enqueue(
        self: &Arc<Self>,
        preferred_account: Option<&str>,
        eligible_accounts: Vec<String>,
        policy: CodexAdmissionPolicy,
        now: Instant,
    ) -> Option<CodexQueueTicket> {
        let mut inner = self.inner.lock().ok()?;
        if inner.waiters.len() >= policy.max_depth {
            return None;
        }
        let seq = inner.next_seq;
        inner.next_seq = inner.next_seq.saturating_add(1);
        inner.waiters.insert(seq, Waiter {
            eligible_accounts,
            preferred_account: preferred_account.map(ToString::to_string),
            affinity_grace_until: now.checked_add(policy.affinity_grace).unwrap_or(now),
        });
        self.depth.store(inner.waiters.len(), Ordering::Release);
        Some(CodexQueueTicket {
            queue: Arc::clone(self),
            seq,
        })
    }

    pub(super) fn update_eligible(&self, seq: u64, accounts: &[String]) {
        if let Ok(mut inner) = self.inner.lock() {
            if let Some(waiter) = inner.waiters.get_mut(&seq) {
                waiter.eligible_accounts = accounts.to_vec();
            }
        }
    }

    /// Whether any request is currently waiting. Lock-free.
    ///
    /// A non-empty queue closes the fast path: a fresh arrival must take a
    /// ticket rather than claim capacity ahead of requests already waiting for
    /// it.
    pub(super) fn is_empty(&self) -> bool {
        self.depth.load(Ordering::Acquire) == 0
    }

    /// Current number of waiters. Lock-free.
    pub(super) fn depth(&self) -> usize {
        self.depth.load(Ordering::Acquire)
    }

    pub(super) fn capacity_changed(&self) -> &Notify {
        &self.capacity_changed
    }

    /// Decide which account, if any, ticket `seq` may take from `available`.
    ///
    /// `available` must be in routing-preference order (quota-sorted), so the
    /// earliest eligible waiter receives the best account. Returns the account
    /// name to attempt; the caller still has to acquire its permit, and may
    /// come back for another round if that races with someone else.
    pub(super) fn claim(&self, seq: u64, available: &[String], now: Instant) -> Option<String> {
        if available.is_empty() {
            return None;
        }
        let inner = self.inner.lock().ok()?;
        let mut unclaimed = available.to_vec();
        for (waiter_seq, waiter) in inner.waiters.iter() {
            if unclaimed.is_empty() {
                return None;
            }
            let taken = unclaimed
                .iter()
                .position(|account| waiter.accepts(account, now));
            if *waiter_seq == seq {
                return taken.map(|index| unclaimed.swap_remove(index));
            }
            if let Some(index) = taken {
                unclaimed.remove(index);
            }
        }
        None
    }

    /// Waiters per account they are holding out for, keyed by account name.
    ///
    /// This is what makes queue pressure visible where it originates: a request
    /// waits because a specific account is saturated, so operators see the
    /// backlog on that account rather than as one opaque service-wide number.
    pub(super) fn affinity_waiters_by_account(
        &self,
        now: Instant,
    ) -> std::collections::HashMap<String, usize> {
        let Ok(inner) = self.inner.lock() else {
            return std::collections::HashMap::new();
        };
        let mut counts = std::collections::HashMap::new();
        for waiter in inner.waiters.values() {
            if let Some(account) = waiter
                .preferred_account
                .as_deref()
                .filter(|_| waiter.is_affinity_bound(now))
            {
                *counts.entry(account.to_string()).or_insert(0) += 1;
            }
        }
        counts
    }

    /// Number of waiters still restricted to their affinity account, for
    /// diagnostics.
    pub(super) fn affinity_bound_waiters(&self, now: Instant) -> usize {
        self.inner
            .lock()
            .map(|inner| {
                inner
                    .waiters
                    .values()
                    .filter(|waiter| waiter.is_affinity_bound(now))
                    .count()
            })
            .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> CodexAdmissionPolicy {
        CodexAdmissionPolicy {
            max_wait: Duration::from_secs(20),
            max_depth: 4,
            affinity_grace: Duration::from_secs(2),
        }
    }

    fn accounts(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_string()).collect()
    }

    #[test]
    fn disjoint_account_groups_and_changed_model_eligibility_do_not_block_each_other() {
        let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
        let now = Instant::now();
        let head = queue
            .enqueue(None, accounts(&["a"]), policy(), now)
            .expect("valid Codex regression fixture");
        let behind = queue
            .enqueue(None, accounts(&["b"]), policy(), now)
            .expect("valid Codex regression fixture");
        assert_eq!(queue.claim(behind.seq(), &accounts(&["b"]), now), Some("b".into()));
        assert_eq!(queue.claim(head.seq(), &accounts(&["b"]), now), None);
        queue.update_eligible(head.seq(), &accounts(&["b"]));
        assert_eq!(queue.claim(behind.seq(), &accounts(&["b"]), now), None);
        queue.update_eligible(head.seq(), &[]);
        assert_eq!(queue.claim(behind.seq(), &accounts(&["b"]), now), Some("b".into()));
    }

    #[test]
    fn an_empty_queue_reports_empty_without_locking() {
        let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
        assert!(queue.is_empty());
        assert_eq!(queue.depth(), 0);

        let ticket = queue
            .enqueue(
                None,
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy(),
                Instant::now(),
            )
            .expect("first waiter");
        assert!(!queue.is_empty());
        assert_eq!(queue.depth(), 1);

        drop(ticket);
        assert!(queue.is_empty());
        assert_eq!(queue.depth(), 0);
    }

    #[test]
    fn the_earliest_waiter_takes_the_best_available_account() {
        let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
        let now = Instant::now();
        let first = queue
            .enqueue(
                None,
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy(),
                now,
            )
            .expect("first waiter");
        let second = queue
            .enqueue(
                None,
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy(),
                now,
            )
            .expect("second waiter");

        // `available` is in routing-preference order, so the head of the queue
        // must receive the first entry.
        assert_eq!(
            queue.claim(first.seq(), &accounts(&["rich", "poor"]), now),
            Some("rich".to_string())
        );
        assert_eq!(
            queue.claim(second.seq(), &accounts(&["rich", "poor"]), now),
            Some("poor".to_string())
        );
    }

    #[test]
    fn an_affinity_bound_waiter_refuses_a_different_account() {
        let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
        let now = Instant::now();
        let ticket = queue
            .enqueue(
                Some("sticky"),
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy(),
                now,
            )
            .expect("affinity waiter");

        assert_eq!(queue.claim(ticket.seq(), &accounts(&["other"]), now), None);
        assert_eq!(
            queue.claim(ticket.seq(), &accounts(&["other", "sticky"]), now),
            Some("sticky".to_string())
        );
    }

    #[test]
    fn an_affinity_bound_waiter_does_not_block_the_queue() {
        let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
        let now = Instant::now();
        let head = queue
            .enqueue(
                Some("busy"),
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy(),
                now,
            )
            .expect("affinity waiter");
        let behind = queue
            .enqueue(
                Some("free"),
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy(),
                now,
            )
            .expect("second waiter");

        // The head is holding out for an account that is not available; it must
        // not consume the account the request behind it can use.
        assert_eq!(queue.claim(head.seq(), &accounts(&["free"]), now), None);
        assert_eq!(queue.claim(behind.seq(), &accounts(&["free"]), now), Some("free".to_string()));
    }

    #[test]
    fn an_impatient_waiter_accepts_any_account_in_ticket_order() {
        let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
        let now = Instant::now();
        let head = queue
            .enqueue(
                Some("busy"),
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy(),
                now,
            )
            .expect("affinity waiter");
        let behind = queue
            .enqueue(
                None,
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy(),
                now,
            )
            .expect("second waiter");
        let past_grace = now + Duration::from_secs(3);

        // Once the grace window closes the head is eligible for anything, and
        // strict ticket order applies again: it wins over the request behind it.
        assert_eq!(
            queue.claim(head.seq(), &accounts(&["free"]), past_grace),
            Some("free".to_string())
        );
        assert_eq!(queue.claim(behind.seq(), &accounts(&["free"]), past_grace), None);
    }

    #[test]
    fn a_departing_waiter_promotes_the_request_behind_it() {
        let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
        let now = Instant::now();
        let head = queue
            .enqueue(
                None,
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy(),
                now,
            )
            .expect("first waiter");
        let behind = queue
            .enqueue(
                None,
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy(),
                now,
            )
            .expect("second waiter");
        assert_eq!(queue.claim(behind.seq(), &accounts(&["only"]), now), None);

        // A client disconnect drops the ticket, which must free the position.
        drop(head);

        assert_eq!(queue.claim(behind.seq(), &accounts(&["only"]), now), Some("only".to_string()));
    }

    #[test]
    fn refuses_arrivals_beyond_the_depth_cap() {
        let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
        let now = Instant::now();
        let policy = CodexAdmissionPolicy {
            max_depth: 2,
            ..policy()
        };
        let _first = queue
            .enqueue(
                None,
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy,
                now,
            )
            .expect("first waiter");
        let second = queue
            .enqueue(
                None,
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy,
                now,
            )
            .expect("second waiter");
        assert!(queue
            .enqueue(
                None,
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy,
                now
            )
            .is_none());

        drop(second);
        assert!(queue
            .enqueue(
                None,
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy,
                now
            )
            .is_some());
    }

    #[test]
    fn claim_is_none_without_capacity_or_for_an_unknown_ticket() {
        let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
        let now = Instant::now();
        let ticket = queue
            .enqueue(
                None,
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy(),
                now,
            )
            .expect("waiter");

        assert_eq!(queue.claim(ticket.seq(), &[], now), None);
        assert_eq!(queue.claim(u64::MAX, &accounts(&["free"]), now), None);
    }

    #[test]
    fn a_zero_budget_policy_is_disabled() {
        assert!(!CodexAdmissionPolicy {
            max_wait: Duration::ZERO,
            ..policy()
        }
        .is_enabled());
        assert!(!CodexAdmissionPolicy {
            max_depth: 0,
            ..policy()
        }
        .is_enabled());
        assert!(policy().is_enabled());
    }

    #[test]
    fn counts_waiters_still_bound_to_their_affinity_account() {
        let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
        let now = Instant::now();
        let _sticky = queue
            .enqueue(
                Some("a"),
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy(),
                now,
            )
            .expect("waiter");
        let _free = queue
            .enqueue(
                None,
                accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
                policy(),
                now,
            )
            .expect("waiter");

        assert_eq!(queue.affinity_bound_waiters(now), 1);
        assert_eq!(queue.affinity_bound_waiters(now + Duration::from_secs(3)), 0);
    }
}
