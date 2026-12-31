//! Strict process-local rolling-window request rate limiter.

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

const RPM_WINDOW: Duration = Duration::from_secs(60);

/// Live request-start capacity, including starts reserved but not dispatched.
#[derive(Debug, Clone, Copy, serde::Serialize, PartialEq, Eq)]
pub struct RpmSnapshot {
    /// Total occupied positions in the rolling window.
    pub observed: u64,
    /// Configured maximum starts.
    pub limit: u64,
    /// Time until another start can be admitted, zero if capacity exists.
    pub retry_after_ms: u64,
}

/// Compact read-only view of the existing admission log. No second history is
/// kept.
#[derive(Debug, Clone, Copy, Default, serde::Serialize, PartialEq, Eq)]
pub struct RpmLoadSnapshot {
    /// Actual upstream starts in the last 60 seconds.
    pub started: u64,
    /// Starts reserved but not yet dispatched.
    pub pending: u64,
    /// Time until admission is possible.
    pub retry_after_ms: u64,
}

/// A rejected request start and the exact time until the oldest live start
/// leaves the rolling window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RpmLimitRejection {
    /// Configured maximum request starts in the rolling window.
    pub limit: u64,
    /// Request starts still present in the rolling window.
    pub observed: u64,
    /// Time until the oldest request start leaves the rolling window.
    pub retry_after: Duration,
}

#[derive(Debug, Clone, Copy)]
struct RequestStart {
    reservation_id: u64,
    started_at: Instant,
    committed: bool,
}

#[derive(Debug, Default)]
struct RpmLimiterInner {
    next_reservation_id: AtomicU64,
    scopes: Mutex<HashMap<String, VecDeque<RequestStart>>>,
}

/// One request start reserved atomically against an RPM scope.
///
/// Dropping an uncommitted reservation removes exactly that start. Call
/// [`commit`](Self::commit) immediately before initiating the upstream request.
#[derive(Debug)]
pub struct RpmReservation {
    inner: Arc<RpmLimiterInner>,
    scope: String,
    reservation_id: Option<u64>,
}

impl RpmReservation {
    /// Keep this request start in the rolling window.
    pub fn commit(self) {
        self.commit_at(Instant::now());
    }

    fn commit_at(mut self, now: Instant) {
        let mut scopes = self
            .inner
            .scopes
            .lock()
            .expect("rpm limiter mutex poisoned");
        if let Some(starts) = scopes.get_mut(&self.scope) {
            if let Some(index) = starts
                .iter()
                .position(|start| Some(start.reservation_id) == self.reservation_id)
            {
                let mut start = starts.remove(index).expect("reserved start");
                start.started_at = now;
                start.committed = true;
                starts.push_back(start);
            }
        }
        self.reservation_id = None;
    }

    /// Commit an accepted request, or roll it back immediately.
    pub fn commit_if(self, accepted: bool) {
        if accepted {
            self.commit();
        }
    }
}

impl Drop for RpmReservation {
    fn drop(&mut self) {
        let Some(reservation_id) = self.reservation_id.take() else {
            return;
        };
        let mut scopes = self
            .inner
            .scopes
            .lock()
            .expect("rpm limiter mutex poisoned");
        let remove_scope = scopes.get_mut(&self.scope).is_some_and(|starts| {
            if let Some(index) = starts
                .iter()
                .position(|start| start.reservation_id == reservation_id)
            {
                starts.remove(index);
            }
            starts.is_empty()
        });
        if remove_scope {
            scopes.remove(&self.scope);
        }
    }
}

/// Process-local strict rolling-window limiter keyed by an upstream identity.
#[derive(Debug, Clone, Default)]
pub struct RpmLimiter {
    inner: Arc<RpmLimiterInner>,
    ceiling: Option<(&'static str, u64)>,
}

impl RpmLimiter {
    /// Apply an additional ceiling to each individual scope in a namespace.
    /// It can only lower a route's own limit and does not create a second log.
    pub fn with_scope_ceiling(prefix: &'static str, ceiling: u64) -> Self {
        Self {
            ceiling: Some((prefix, ceiling)),
            ..Self::default()
        }
    }

    /// Return the applicable per-scope ceiling, if configured.
    pub fn scope_ceiling(&self, scope: &str) -> Option<u64> {
        self.ceiling
            .and_then(|(prefix, ceiling)| scope.starts_with(prefix).then_some(ceiling))
    }

    fn effective_limit(&self, scope: &str, limit: u64) -> u64 {
        self.scope_ceiling(scope)
            .map_or(limit, |max| limit.min(max))
    }

    /// Read the same rolling window used by admission without reserving a
    /// start.
    pub fn snapshot(&self, scope: &str, limit: u64, now: Instant) -> RpmSnapshot {
        let limit = self.effective_limit(scope, limit);
        let mut scopes = self
            .inner
            .scopes
            .lock()
            .expect("rpm limiter mutex poisoned");
        let Some(starts) = scopes.get_mut(scope) else {
            return RpmSnapshot {
                observed: 0,
                limit,
                retry_after_ms: if limit == 0 { 60_000 } else { 0 },
            };
        };
        prune_expired(starts, now);
        RpmSnapshot {
            observed: starts.len() as u64,
            limit,
            retry_after_ms: rejection(starts, limit, now).map_or(0, |rejection| {
                rejection.retry_after.as_millis().min(u128::from(u64::MAX)) as u64
            }),
        }
    }

    /// Snapshot candidate identities with one lock and one reusable scope
    /// buffer. Results follow input order; aliases read the same log. Empty
    /// histories are removed, and an unseen identity never allocates
    /// persistent state.
    pub fn load_snapshots<'a>(
        &self,
        prefix: &str,
        identities: impl IntoIterator<Item = (&'a str, u64)>,
        now: Instant,
    ) -> Vec<RpmLoadSnapshot> {
        let mut scopes = self
            .inner
            .scopes
            .lock()
            .expect("rpm limiter mutex poisoned");
        let mut scope = String::with_capacity(prefix.len() + 64);
        identities
            .into_iter()
            .map(|(identity, limit)| {
                scope.clear();
                scope.push_str(prefix);
                scope.push_str(identity);
                let limit = self.effective_limit(&scope, limit);
                let Some(starts) = scopes.get_mut(scope.as_str()) else {
                    return RpmLoadSnapshot {
                        retry_after_ms: if limit == 0 { 60_000 } else { 0 },
                        ..Default::default()
                    };
                };
                prune_expired(starts, now);
                let started = starts.iter().filter(|start| start.committed).count() as u64;
                let result = RpmLoadSnapshot {
                    started,
                    pending: starts.len() as u64 - started,
                    retry_after_ms: rejection(starts, limit, now)
                        .map_or(0, |r| r.retry_after.as_millis().min(u128::from(u64::MAX)) as u64),
                };
                if starts.is_empty() {
                    scopes.remove(scope.as_str());
                }
                result
            })
            .collect()
    }

    /// Atomically reserve one request start, or return the rolling-window wait.
    pub fn try_reserve(
        &self,
        scope: &str,
        limit: u64,
        now: Instant,
    ) -> Result<RpmReservation, RpmLimitRejection> {
        let limit = self.effective_limit(scope, limit);
        let mut scopes = self
            .inner
            .scopes
            .lock()
            .expect("rpm limiter mutex poisoned");
        let starts = scopes.entry(scope.to_string()).or_default();
        prune_expired(starts, now);
        if let Some(rejection) = rejection(starts, limit, now) {
            return Err(rejection);
        }
        let reservation_id = self
            .inner
            .next_reservation_id
            .fetch_add(1, Ordering::Relaxed);
        starts.push_back(RequestStart {
            reservation_id,
            started_at: now,
            committed: false,
        });
        Ok(RpmReservation {
            inner: Arc::clone(&self.inner),
            scope: scope.to_string(),
            reservation_id: Some(reservation_id),
        })
    }
}

fn prune_expired(starts: &mut VecDeque<RequestStart>, now: Instant) {
    // An unsent request may be awaiting auth/preparation longer than a window.
    // Its reservation remains occupied until commit or cancellation.
    starts.retain(|start| {
        !start.committed || now.saturating_duration_since(start.started_at) < RPM_WINDOW
    });
}

fn rejection(
    starts: &VecDeque<RequestStart>,
    limit: u64,
    now: Instant,
) -> Option<RpmLimitRejection> {
    let observed = u64::try_from(starts.len()).unwrap_or(u64::MAX);
    if limit > 0 && observed < limit {
        return None;
    }
    let retry_after = if limit == 0 {
        RPM_WINDOW
    } else {
        let mut waits: Vec<_> = starts
            .iter()
            .map(|start| {
                if start.committed {
                    RPM_WINDOW.saturating_sub(now.saturating_duration_since(start.started_at))
                } else {
                    Duration::from_millis(250)
                }
            })
            .collect();
        let index = observed.saturating_sub(limit) as usize;
        waits.select_nth_unstable(index);
        waits[index]
    };
    Some(RpmLimitRejection {
        limit,
        observed,
        retry_after,
    })
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, thread};

    use super::*;

    #[test]
    fn load_snapshots_track_commits_aliases_rollbacks_and_window_expiry() {
        let limiter = RpmLimiter::default();
        let now = Instant::now();
        let first = limiter
            .try_reserve("kiro:shared", 5, now)
            .expect("valid RPM fixture");
        let second = limiter
            .try_reserve("kiro:shared", 5, now)
            .expect("valid RPM fixture");
        first.commit_at(now);
        let snapshot =
            limiter.load_snapshots("kiro:", [("shared", 5), ("shared", 5), ("new", 5)], now);
        assert_eq!(snapshot[0], RpmLoadSnapshot {
            started: 1,
            pending: 1,
            retry_after_ms: 0
        });
        assert_eq!(snapshot[0], snapshot[1]);
        assert_eq!(snapshot[2], RpmLoadSnapshot::default());
        drop(second);
        assert_eq!(limiter.load_snapshots("kiro:", [("shared", 5)], now)[0].pending, 0);
        assert_eq!(
            limiter.load_snapshots("kiro:", [("shared", 5)], now + RPM_WINDOW)[0],
            RpmLoadSnapshot::default()
        );
        assert!(limiter
            .inner
            .scopes
            .lock()
            .expect("valid RPM fixture")
            .is_empty());
    }

    #[test]
    fn load_snapshots_for_hundreds_of_accounts_keep_no_additional_history() {
        let limiter = RpmLimiter::default();
        let now = Instant::now();
        let names = (0..500).map(|n| format!("account-{n}")).collect::<Vec<_>>();
        for name in &names {
            limiter
                .try_reserve(&format!("kiro:{name}"), 5, now)
                .expect("valid RPM fixture")
                .commit_at(now);
        }
        for _ in 0..10 {
            let loads =
                limiter.load_snapshots("kiro:", names.iter().map(|name| (name.as_str(), 5)), now);
            assert_eq!(loads.len(), 500);
            assert!(loads
                .iter()
                .all(|load| load.started == 1 && load.pending == 0));
            assert_eq!(
                limiter
                    .inner
                    .scopes
                    .lock()
                    .expect("valid RPM fixture")
                    .len(),
                500
            );
        }
        limiter.load_snapshots(
            "kiro:",
            names.iter().map(|name| (name.as_str(), 5)),
            now + RPM_WINDOW,
        );
        assert!(limiter
            .inner
            .scopes
            .lock()
            .expect("valid RPM fixture")
            .is_empty());
    }

    #[test]
    fn a_scope_ceiling_is_shared_by_aliases_and_cannot_raise_a_route_limit() {
        let now = Instant::now();
        let rpm = RpmLimiter::with_scope_ceiling("kiro:", 2);
        let first = rpm.try_reserve("kiro:id", 10, now).expect("first start");
        assert!(rpm.try_reserve("kiro:id", 1, now).is_err());
        let clone = rpm.clone();
        let second = clone
            .try_reserve("kiro:id", 30, now)
            .expect("second pending");
        assert_eq!(
            clone
                .try_reserve("kiro:id", 40, now)
                .expect_err("full")
                .limit,
            2
        );
        let loads = rpm.load_snapshots("kiro:", [("id", 40), ("other", 40)], now);
        assert_eq!(loads[0].pending, 2);
        assert!(loads[0].retry_after_ms > 0);
        assert_eq!(loads[1].retry_after_ms, 0);
        drop(second);
        first.commit_at(now);
        assert_eq!(rpm.snapshot("kiro:id", 20, now).limit, 2);
        assert_eq!(rpm.snapshot("other:id", 20, now).limit, 20);
        assert_eq!(
            rpm.snapshot("kiro:id", 1, now + Duration::from_secs(60))
                .observed,
            0
        );
    }

    #[test]
    fn rejects_the_first_start_beyond_the_rolling_limit() {
        let limiter = RpmLimiter::default();
        let now = Instant::now();

        limiter
            .try_reserve("kiro:a", 2, now)
            .expect("first reservation")
            .commit_at(now);
        limiter
            .try_reserve("kiro:a", 2, now)
            .expect("second reservation")
            .commit_at(now);
        limiter
            .try_reserve("kiro:b", 2, now)
            .expect("independent scope")
            .commit_at(now);
        assert_eq!(
            limiter
                .try_reserve("kiro:a", 2, now)
                .expect_err("third reservation must exceed the RPM limit"),
            RpmLimitRejection {
                limit: 2,
                observed: 2,
                retry_after: RPM_WINDOW,
            }
        );
    }

    #[test]
    fn releases_a_start_exactly_at_the_window_boundary() {
        let limiter = RpmLimiter::default();
        let started = Instant::now();
        let now = started;
        limiter
            .try_reserve("kiro:a", 1, started)
            .expect("the first request start should be admitted")
            .commit_at(now);

        assert!(limiter
            .try_reserve("kiro:a", 1, started + RPM_WINDOW - Duration::from_millis(1))
            .is_err());
        assert!(limiter
            .try_reserve("kiro:a", 1, started + RPM_WINDOW)
            .is_ok());
    }

    #[test]
    fn applies_dynamic_limit_changes_to_the_live_window() {
        let limiter = RpmLimiter::default();
        let now = Instant::now();
        for _ in 0..3 {
            limiter
                .try_reserve("anthropic:a", 3, now)
                .expect("request starts below the configured limit should be admitted")
                .commit_at(now);
        }

        assert!(limiter.try_reserve("anthropic:a", 2, now).is_err());
        assert!(limiter.try_reserve("anthropic:a", 4, now).is_ok());
    }

    #[test]
    fn lowering_the_limit_waits_until_enough_starts_expire() {
        let limiter = RpmLimiter::default();
        let now = Instant::now();
        for seconds in [0, 10, 20] {
            limiter
                .try_reserve("global", 3, now + Duration::from_secs(seconds))
                .expect("admission")
                .commit_at(now + Duration::from_secs(seconds));
        }
        let rejected = limiter
            .try_reserve("global", 1, now + Duration::from_secs(30))
            .expect_err("lowered limit");
        assert_eq!(rejected.retry_after, Duration::from_secs(50));
    }

    #[test]
    fn pending_admission_survives_a_window_and_counts_from_the_actual_send() {
        let limiter = RpmLimiter::default();
        let start = Instant::now();
        let pending = limiter
            .try_reserve("kiro:a", 1, start)
            .expect("valid Kiro regression fixture");
        let send = start + RPM_WINDOW * 2;
        assert!(limiter.try_reserve("kiro:a", 1, send).is_err());
        pending.commit_at(send);
        assert!(limiter
            .try_reserve("kiro:a", 1, send + RPM_WINDOW - Duration::from_millis(1))
            .is_err());
        assert!(limiter.try_reserve("kiro:a", 1, send + RPM_WINDOW).is_ok());
    }

    #[test]
    fn rolls_back_an_uncommitted_reservation() {
        let limiter = RpmLimiter::default();
        let now = Instant::now();
        let reservation = limiter.try_reserve("kiro:a", 1, now).expect("reservation");
        assert!(limiter.try_reserve("kiro:a", 1, now).is_err());

        drop(reservation);

        assert!(limiter.try_reserve("kiro:a", 1, now).is_ok());
    }

    #[test]
    fn rollback_removes_only_its_own_reservation() {
        let limiter = RpmLimiter::default();
        let now = Instant::now();
        let rolled_back = limiter
            .try_reserve("kiro:a", 2, now)
            .expect("rollback reservation");
        limiter
            .try_reserve("kiro:a", 2, now)
            .expect("committed reservation")
            .commit_at(now);

        drop(rolled_back);

        limiter
            .try_reserve("kiro:a", 2, now)
            .expect("one slot should be free")
            .commit_at(now);
        assert!(limiter.try_reserve("kiro:a", 2, now).is_err());
    }

    #[test]
    fn ten_starts_across_concurrent_route_limits_share_the_full_minute() {
        let limiter = RpmLimiter::with_scope_ceiling("kiro:", 10);
        let now = Instant::now();
        let threads = (0..32)
            .map(|i| {
                let caller = limiter.clone();
                thread::spawn(move || {
                    let per_route = [10, 20, 60, 100][i % 4];
                    caller
                        .try_reserve("kiro:one", per_route, now)
                        .map(|s| s.commit_at(now))
                        .is_ok()
                })
            })
            .collect::<Vec<_>>();
        let accepted = threads
            .into_iter()
            .map(|t| t.join().expect("caller"))
            .filter(|ok| *ok)
            .count();
        assert_eq!(accepted, 10);
        assert!(limiter
            .try_reserve("kiro:one", 60, now + Duration::from_millis(59_999))
            .is_err());
        assert!(limiter.try_reserve("kiro:two", 60, now).is_ok());
        assert!(limiter
            .try_reserve("kiro:one", 60, now + RPM_WINDOW)
            .is_ok());
    }

    #[test]
    fn concurrent_callers_cannot_overrun_the_limit() {
        let limiter = Arc::new(RpmLimiter::default());
        let now = Instant::now();
        let threads = (0..32)
            .map(|_| {
                let limiter = Arc::clone(&limiter);
                thread::spawn(move || match limiter.try_reserve("kiro:shared", 7, now) {
                    Ok(reservation) => {
                        reservation.commit_at(now);
                        true
                    },
                    Err(_) => false,
                })
            })
            .collect::<Vec<_>>();
        let allowed = threads
            .into_iter()
            .map(|thread| thread.join().expect("limiter thread"))
            .filter(|allowed| *allowed)
            .count();

        assert_eq!(allowed, 7);
    }
}
