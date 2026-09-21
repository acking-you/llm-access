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

    pub(super) fn update_eligible(&self, seq: u64, accounts: &[String], preferred: Option<&str>) {
        if let Ok(mut inner) = self.inner.lock() {
            if let Some(waiter) = inner.waiters.get_mut(&seq) {
                waiter.eligible_accounts = accounts.to_vec();
                // Never extend the original grace deadline during a recheck.
                waiter.preferred_account = preferred.map(str::to_owned);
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

    /// An immediate request can use capacity that no older waiter can claim.
    pub(super) fn available_for_new_request(
        &self,
        available: &[String],
        now: Instant,
    ) -> Vec<String> {
        let Ok(inner) = self.inner.lock() else { return Vec::new() };
        let mut unclaimed = available.to_vec();
        for waiter in inner.waiters.values() {
            if let Some(index) = unclaimed
                .iter()
                .position(|account| waiter.accepts(account, now))
            {
                unclaimed.remove(index);
            }
        }
        unclaimed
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
mod tests;
