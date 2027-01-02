//! Account-scoped request scheduler with per-account and proxy cooldown
//! tracking.
//!
//! [`KiroRequestScheduler`] keeps local concurrency and pacing state per Kiro
//! account instead of globally. The provider can therefore skip a throttled
//! account and immediately try the next one, only waiting when every eligible
//! account is locally blocked or cooling down.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

pub mod refusals;
mod sessions;

use parking_lot::Mutex;
pub use sessions::SessionLoad;
use tokio::sync::Notify;

#[derive(Debug, Clone)]
struct AccountSchedulerState {
    in_flight: usize,
    next_start_at: Instant,
}

#[derive(Debug, Clone)]
struct AccountCooldownEntry {
    until: Instant,
    reason: String,
}

/// Active cooldown state for a single account, returned by
/// [`KiroRequestScheduler::cooldown_for_account`].
#[derive(Debug, Clone)]
pub struct AccountCooldown {
    pub remaining: Duration,
    pub reason: String,
}

/// Why the scheduler refused to start a request on an account right now.
#[derive(Debug, Clone)]
pub struct AccountLocalThrottle {
    pub wait: Option<Duration>,
    pub reason: &'static str,
    pub in_flight: usize,
    pub max_concurrency: usize,
    pub min_start_interval_ms: u64,
}

/// Per-account local limiter plus upstream cooldown tracker.
#[derive(Debug, Clone)]
pub struct KiroRequestScheduler {
    states: Arc<Mutex<HashMap<String, AccountSchedulerState>>>,
    // One watermark per upstream identity. An older in-flight request may
    // still hold a stale route after a newer request confirmed a refill.
    exhausted_at: Arc<Mutex<HashMap<String, i64>>>,
    cooldowns: Arc<Mutex<HashMap<String, AccountCooldownEntry>>>,
    proxy_cooldowns: Arc<Mutex<HashMap<String, AccountCooldownEntry>>>,
    last_started_at: Arc<Mutex<HashMap<String, Instant>>>,
    notify: Arc<Notify>,
    selection: Arc<Mutex<()>>,
    sessions: Arc<Mutex<sessions::Pool>>,
    pub refusals: Arc<refusals::Book>,
}

/// RAII guard representing one in-flight request slot for a specific account.
#[derive(Debug)]
pub struct KiroRequestLease {
    scheduler: Arc<KiroRequestScheduler>,
    account_name: String,
    released: bool,
    waited_ms: u64,
    session: Option<sessions::Reservation>,
}

impl KiroRequestScheduler {
    /// Number of distinct recent business conversations admitted per account.
    pub const DEFAULT_SESSION_LIMIT: usize = 3;
    /// Idle time starts when the last active response releases its lease.
    pub const DEFAULT_SESSION_IDLE_SECONDS: u64 = 60;

    pub fn new() -> Arc<Self> {
        Self::with_sessions(Self::DEFAULT_SESSION_LIMIT, Self::DEFAULT_SESSION_IDLE_SECONDS)
    }

    /// Limits are shared by every key that routes to one upstream identity.
    pub fn with_sessions(limit: usize, idle_seconds: u64) -> Arc<Self> {
        Self::with_protection(limit, idle_seconds, true)
    }

    /// Sites may opt out to keep the legacy same-account model switch.
    pub fn with_protection(limit: usize, idle_seconds: u64, enabled: bool) -> Arc<Self> {
        Arc::new(Self {
            refusals: Arc::new(refusals::Book::new(enabled)),
            sessions: Arc::new(Mutex::new(sessions::Pool::new(limit, idle_seconds))),
            states: Arc::new(Mutex::new(HashMap::new())),
            exhausted_at: Default::default(),
            cooldowns: Arc::new(Mutex::new(HashMap::new())),
            proxy_cooldowns: Arc::new(Mutex::new(HashMap::new())),
            last_started_at: Arc::new(Mutex::new(HashMap::new())),
            notify: Arc::new(Notify::new()),
            selection: Arc::new(Mutex::new(())),
        })
    }

    /// Serialize a cold selection's snapshot/rank/reserve step, never I/O or
    /// waits. Prevents simultaneous new sessions from choosing the same
    /// stale minimum.
    pub fn with_selection<T>(&self, select: impl FnOnce() -> T) -> T {
        let _guard = self.selection.lock();
        select()
    }

    /// Borrow identity strings and return only fixed-size load values. This
    /// reuses concurrency and last-use state already owned by the scheduler.
    pub fn load_snapshots<'a>(
        &self,
        identities: impl IntoIterator<Item = &'a str>,
    ) -> Vec<(usize, Option<Instant>)> {
        let states = self.states.lock();
        let last_started = self.last_started_at.lock();
        identities
            .into_iter()
            .map(|identity| {
                (
                    states.get(identity).map_or(0, |state| state.in_flight),
                    last_started.get(identity).copied(),
                )
            })
            .collect()
    }

    /// Attempt to reserve one local request slot for `account_name` without
    /// blocking. Callers can rotate to another account when this returns
    /// [`AccountLocalThrottle`].
    pub fn try_acquire(
        self: &Arc<Self>,
        account_name: &str,
        max_concurrency: u64,
        min_start_interval_ms: u64,
        queued_at: Instant,
    ) -> Result<KiroRequestLease, AccountLocalThrottle> {
        self.try_acquire_for_session(
            account_name,
            max_concurrency,
            min_start_interval_ms,
            queued_at,
            None,
        )
    }

    /// A non-reserving hint for skipping an affinity wait. Final admission
    /// always rechecks capacity under the scheduler lock.
    pub fn session_full_for(&self, account: &str, root: &str) -> bool {
        self.sessions.lock().full_for(account, root, Instant::now())
    }

    /// Report unexpired reservations without allocating an account entry.
    pub fn session_load(&self, account: &str) -> SessionLoad {
        self.sessions.lock().load(account, Instant::now())
    }

    /// Acquire the conversation and execution permits together. Auxiliary
    /// calls only reserve execution capacity. A rejected call changes neither.
    pub fn try_acquire_for_session(
        self: &Arc<Self>,
        account_name: &str,
        max_concurrency: u64,
        min_start_interval_ms: u64,
        queued_at: Instant,
        root: Option<&str>,
    ) -> Result<KiroRequestLease, AccountLocalThrottle> {
        let max_concurrency = max_concurrency.max(1) as usize;
        let mut states = self.states.lock();
        // Read time after acquiring the lock. Contending tasks may enter
        // in a different order from their queue timestamps, even at 0 ms.
        let now = Instant::now();
        let (in_flight, next) = states
            .get(account_name)
            .map_or((0, now), |s| (s.in_flight, s.next_start_at));
        let throttle = |reason, wait| AccountLocalThrottle {
            wait,
            reason,
            in_flight,
            max_concurrency,
            min_start_interval_ms,
        };
        // Even auxiliary or preselected routes must respect an intervening
        // content refusal. Do not reserve a session on a rejected identity.
        if let Some(hold) = self.refusals.account(account_name) {
            return Err(throttle("refusal_cooldown", Some(hold.remaining())));
        }
        let busy = if in_flight >= max_concurrency {
            Some(throttle("local_concurrency_limit", None))
        } else if now < next {
            Some(throttle("local_start_interval", Some(next.saturating_duration_since(now))))
        } else {
            None
        };
        let session = if let Some(root) = root {
            let mut sessions = self.sessions.lock();
            let Some(reservation) = sessions.reserve(account_name, root, now) else {
                return Err(throttle("session_pool_full", None));
            };
            if let Some(rejection) = busy {
                sessions.release(account_name, &reservation, now);
                return Err(rejection);
            }
            Some(reservation)
        } else {
            if let Some(rejection) = busy {
                return Err(rejection);
            }
            None
        };
        states.insert(account_name.to_owned(), AccountSchedulerState {
            in_flight: in_flight + 1,
            next_start_at: now + Duration::from_millis(min_start_interval_ms),
        });
        self.last_started_at
            .lock()
            .insert(account_name.to_string(), now);

        Ok(KiroRequestLease {
            scheduler: self.clone(),
            account_name: account_name.to_string(),
            released: false,
            session,
            waited_ms: queued_at.elapsed().as_millis() as u64,
        })
    }

    /// Subscribe before inspecting slots so a release or 402 between the
    /// inspection and the first poll cannot be missed.
    pub fn availability_change(&self) -> impl std::future::Future<Output = ()> + '_ {
        self.notify.notified()
    }

    /// Wait for either a local slot release notification or an optional
    /// timeout, whichever happens first.
    pub async fn wait_for_available(&self, wait: Option<Duration>) {
        match wait {
            Some(duration) => {
                tokio::select! {
                    _ = self.notify.notified() => {},
                    _ = tokio::time::sleep(duration) => {},
                }
            },
            None => self.notify.notified().await,
        }
    }

    /// Publish an observed HTTP 402 before awaiting the durable status write.
    pub fn mark_quota_exhausted(&self, identity: &str, at_ms: i64) {
        self.exhausted_at
            .lock()
            .entry(identity.to_owned())
            .and_modify(|at| *at = (*at).max(at_ms))
            .or_insert(at_ms);
        self.notify.notify_waiters();
    }

    /// Timestamp of the most recent 402 headers, independent of how long
    /// the error body subsequently took to read.
    pub fn quota_exhausted_at(&self, identity: &str) -> Option<i64> {
        self.exhausted_at.lock().get(identity).copied()
    }

    /// A positive balance must have been checked *after* the last 402.
    /// Rechecking an old snapshot or an alias cannot release that hold.
    pub fn quota_blocked(&self, identity: &str, funded_at_ms: Option<i64>) -> bool {
        self.quota_exhausted_at(identity)
            .is_some_and(|at| funded_at_ms.is_none_or(|confirmed| confirmed <= at))
    }

    /// Return the remaining upstream cooldown for `account_name`, or `None` if
    /// expired/absent.
    pub fn cooldown_for_account(&self, account_name: &str) -> Option<AccountCooldown> {
        let now = Instant::now();
        let mut cooldowns = self.cooldowns.lock();
        let regular = match cooldowns.get(account_name).cloned() {
            Some(entry) if entry.until > now => Some(AccountCooldown {
                remaining: entry.until.saturating_duration_since(now),
                reason: entry.reason,
            }),
            Some(_) => {
                cooldowns.remove(account_name);
                None
            },
            None => None,
        };
        drop(cooldowns);
        let refusal = self
            .refusals
            .account(account_name)
            .map(|hold| AccountCooldown {
                remaining: hold.remaining(),
                reason: "kiro_refusal_cooldown".to_owned(),
            });
        regular
            .into_iter()
            .chain(refusal)
            .max_by_key(|entry| entry.remaining)
    }

    /// Record an upstream-imposed cooldown for `account_name` so it is skipped
    /// by the provider until the window expires.
    pub fn mark_account_cooldown(
        &self,
        account_name: &str,
        duration: Duration,
        reason: impl Into<String>,
    ) {
        let reason = reason.into();
        let until = Instant::now() + duration;
        self.cooldowns
            .lock()
            .insert(account_name.to_string(), AccountCooldownEntry {
                until,
                reason: reason.clone(),
            });
        tracing::warn!(
            account_name,
            cooldown_ms = duration.as_millis() as u64,
            reason,
            "marked kiro account in upstream cooldown window"
        );
        self.notify.notify_waiters();
    }

    /// Return the shortest remaining upstream cooldown across all accounts,
    /// pruning expired entries.
    pub fn shortest_cooldown(&self) -> Option<Duration> {
        let now = Instant::now();
        let mut cooldowns = self.cooldowns.lock();
        cooldowns.retain(|_, entry| entry.until > now);
        cooldowns
            .values()
            .map(|entry| entry.until.saturating_duration_since(now))
            .chain(self.refusals.shortest())
            .min()
    }

    /// Return all active proxy cooldowns, pruning expired entries first.
    pub fn proxy_cooldown_snapshot(&self) -> HashMap<String, AccountCooldown> {
        let now = Instant::now();
        let mut cooldowns = self.proxy_cooldowns.lock();
        cooldowns.retain(|_, entry| entry.until > now);
        cooldowns
            .iter()
            .map(|(proxy_key, entry)| {
                (proxy_key.clone(), AccountCooldown {
                    remaining: entry.until.saturating_duration_since(now),
                    reason: entry.reason.clone(),
                })
            })
            .collect()
    }

    /// Record an upstream-imposed cooldown for one proxy. Provider selection
    /// deprioritizes accounts using this proxy while still keeping them as a
    /// fallback if every better option is unavailable.
    pub fn mark_proxy_cooldown(
        &self,
        proxy_key: &str,
        duration: Duration,
        reason: impl Into<String>,
    ) {
        let reason = reason.into();
        let until = Instant::now() + duration;
        self.proxy_cooldowns
            .lock()
            .insert(proxy_key.to_string(), AccountCooldownEntry {
                until,
                reason: reason.clone(),
            });
        tracing::warn!(
            proxy_key,
            cooldown_ms = duration.as_millis() as u64,
            reason,
            "marked kiro upstream proxy in cooldown window"
        );
        self.notify.notify_waiters();
    }

    pub fn last_started_snapshot(&self) -> HashMap<String, Instant> {
        self.last_started_at.lock().clone()
    }

    pub fn notify_config_changed(&self) {
        self.notify.notify_waiters();
    }

    fn release(&self, account_name: &str, reservation: Option<&sessions::Reservation>) {
        {
            let mut states = self.states.lock();
            let now = Instant::now();
            if let Some(slot) = reservation {
                self.sessions.lock().release(account_name, slot, now);
            }
            let remove_entry = if let Some(state) = states.get_mut(account_name) {
                if state.in_flight > 0 {
                    state.in_flight -= 1;
                }
                state.in_flight == 0 && state.next_start_at <= now
            } else {
                false
            };
            if remove_entry {
                states.remove(account_name);
            }
        }
        self.notify.notify_waiters();
    }
}

impl KiroRequestLease {
    /// Only an admitted response should leave an idle reservation behind.
    pub fn establish_session(&mut self) {
        if let Some(session) = self.session.as_mut() {
            session.established = true;
        }
    }

    /// Capture the load and reuse flag at admission, when a session was
    /// requested.
    pub fn session(&self) -> Option<(SessionLoad, bool)> {
        self.session.as_ref().map(|slot| (slot.load, slot.reused))
    }

    pub fn waited_ms(&self) -> u64 {
        self.waited_ms
    }
}

impl Drop for KiroRequestLease {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        self.scheduler
            .release(&self.account_name, self.session.as_ref());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scheduler_enforces_per_account_concurrency() {
        let scheduler = KiroRequestScheduler::new();
        let started = Instant::now();
        let first = scheduler
            .try_acquire("alpha", 1, 0, started)
            .expect("first acquire should succeed");
        let blocked = scheduler
            .try_acquire("alpha", 1, 0, started)
            .expect_err("second acquire should be blocked");
        assert_eq!(blocked.reason, "local_concurrency_limit");
        assert_eq!(blocked.in_flight, 1);
        drop(first);
        scheduler
            .try_acquire("alpha", 1, 0, started)
            .expect("acquire should succeed after release");
    }

    #[test]
    fn scheduler_enforces_per_account_start_interval() {
        let scheduler = KiroRequestScheduler::new();
        let started = Instant::now();
        let first = scheduler
            .try_acquire("alpha", 2, 80, started)
            .expect("first acquire should succeed");
        drop(first);
        let blocked = scheduler
            .try_acquire("alpha", 2, 80, started)
            .expect_err("second acquire should be blocked by spacing");
        assert_eq!(blocked.reason, "local_start_interval");
        assert!(blocked.wait.expect("spacing wait should exist") >= Duration::from_millis(70));
    }

    #[test]
    fn scheduler_state_is_isolated_per_account() {
        let scheduler = KiroRequestScheduler::new();
        let started = Instant::now();
        let first = scheduler
            .try_acquire("alpha", 1, 0, started)
            .expect("alpha should acquire");
        scheduler
            .try_acquire("beta", 1, 0, started)
            .expect("beta should remain available");
        drop(first);
    }

    #[test]
    fn cooldown_entries_expire() {
        let scheduler = KiroRequestScheduler::new();
        scheduler.mark_account_cooldown("alpha", Duration::from_millis(20), "rate limit");
        let cooldown = scheduler
            .cooldown_for_account("alpha")
            .expect("cooldown should exist");
        assert_eq!(cooldown.reason, "rate limit");
        std::thread::sleep(Duration::from_millis(25));
        assert!(scheduler.cooldown_for_account("alpha").is_none());
    }
}
