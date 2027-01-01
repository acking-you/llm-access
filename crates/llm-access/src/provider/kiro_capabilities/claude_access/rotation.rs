//! One daily pass on the primary, paced over the first half-hour in UTC+8.
//! No catch-up after downtime. PostgreSQL owns the once-per-night claim, so
//! even a restart inside the window cannot repeat an account visit.
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, LazyLock},
    time::Duration,
};

use llm_access_core::store::AdminKiroAccountStore;
use parking_lot::Mutex;
use serde::Serialize;
use tokio::{task::JoinSet, time::Instant};

use super::{identity, identity_digest, refresh_one, skip, Outcome, ProviderState, TIMEOUT};
use crate::provider::util::now_millis;

const DAY: i64 = 86_400_000;
const ZONE: i64 = 8 * 3_600_000;
const WINDOW: i64 = 30 * 60_000;
// Keep the last successful listing through the next complete window,
// including when an account moves from the first slot to the last.
pub(in crate::provider) const INVENTORY_TTL: Duration =
    Duration::from_millis((DAY + WINDOW) as u64);
const MAX_ACCOUNTS: usize = 4096;
const MAX_IN_FLIGHT: usize = 2;
const WIRE_GAP: Duration = Duration::from_millis(200);

// Only use idle slots. Never turn a missed slot into a burst of catch-up
// requests or block a user request waiting for background work.
fn low_traffic(active: u32, rpm: u32) -> bool {
    active == 0 && rpm <= 4
}

pub(super) fn quiet(provider: &ProviderState) -> bool {
    let load = provider.request_activity.snapshot(None);
    low_traffic(load.in_flight, load.rpm)
}

/// Space physical discoveries even during manual checks, simultaneous
/// business requests, pagination and transport retries.
pub(in crate::provider) async fn pace() {
    static LAST: tokio::sync::Mutex<Option<Instant>> = tokio::sync::Mutex::const_new(None);
    let mut last = LAST.lock().await;
    if let Some(start) = *last {
        tokio::time::sleep_until(start + WIRE_GAP).await;
    }
    *last = Some(Instant::now());
}

#[derive(Clone, Default, Serialize)]
pub(crate) struct Status {
    enabled: bool,
    inventory_stale: bool,
    eligible: usize,
    window_start_ms: i64,
    window_seconds: i64,
    interval_ms: i64,
    refreshed: usize,
    skipped: usize,
    failed: usize,
    #[serde(skip)]
    next: HashMap<String, i64>,
}

static STATUS: LazyLock<Mutex<Status>> = LazyLock::new(Mutex::default);

pub(crate) fn configured() -> bool {
    std::env::var("LLM_ACCESS_KIRO_CATALOG_ROTATION").as_deref() == Ok("1")
}

pub(crate) fn status() -> Status {
    STATUS.lock().clone()
}

impl Status {
    pub(super) fn estimate(&self, name: &str) -> Option<i64> {
        self.next.get(name).copied()
    }
}

fn next_window(now: i64) -> i64 {
    let midnight = (now + ZONE).div_euclid(DAY) * DAY - ZONE;
    if now >= midnight + WINDOW {
        midnight + DAY
    } else {
        midnight
    }
}

fn slots(mut names: Vec<String>, midnight: i64) -> Vec<(String, i64)> {
    // Avoid grouping neighboring imports; the spacing is deterministic on
    // reload, including for an account seen just before shutdown.
    names.sort_by_cached_key(|name| identity_digest(name));
    let count = names.len() as i64;
    names
        .into_iter()
        .enumerate()
        .map(|(index, name)| {
            let offset = WINDOW * index as i64 / count;
            (name, midnight + offset)
        })
        .collect()
}

async fn inventory(
    store: &dyn AdminKiroAccountStore,
    provider: &ProviderState,
) -> anyhow::Result<Vec<String>> {
    use super::super::pool_catalog::{restore_missing, Lookup};
    let started = Instant::now();
    let accounts = store.list_admin_kiro_accounts().await?;
    anyhow::ensure!(accounts.len() <= MAX_ACCOUNTS, "catalog rotation inventory exceeds limit");
    let mut seen = HashSet::new();
    let lookups: Vec<_> = accounts
        .iter()
        .filter_map(|account| {
            let credits = account.balance.as_ref().map(|b| b.remaining);
            if skip(account.disabled, credits, Some(&account.cache.status)).is_some()
                || !llm_access_core::store::kiro_review::funded(credits, account.minimum_remaining_credits_before_block)
                || !seen.insert(identity(account))
            {
                return None;
            }
            Some(Lookup { name: &account.name, identity: identity(account), key: super::account_key(account) })
        })
        .collect();
    let names: Vec<_> = lookups
        .iter()
        .map(|lookup| lookup.name.to_owned())
        .collect();
    let restored = restore_missing(lookups, provider.route_store().as_ref()).await;
    tracing::info!(
        restored,
        eligible = names.len(),
        elapsed_ms = started.elapsed().as_millis() as u64,
        "Kiro inventory warmup"
    );
    Ok(names)
}

async fn load(
    store: &dyn AdminKiroAccountStore,
    provider: &ProviderState,
    midnight: i64,
) -> Vec<(String, i64)> {
    let result = tokio::time::timeout(Duration::from_secs(12), inventory(store, provider)).await;
    let (names, stale) = match result {
        Ok(Ok(names)) => (names, false),
        _ => {
            tracing::warn!("nightly Kiro catalog inventory unavailable, skipping this pass");
            (Vec::new(), true)
        },
    };
    let entries = slots(names, midnight);
    let mut status = STATUS.lock();
    status.enabled = true;
    status.inventory_stale = stale;
    status.eligible = entries.len();
    status.window_start_ms = midnight;
    status.window_seconds = WINDOW / 1000;
    status.interval_ms = WINDOW.checked_div(entries.len() as i64).unwrap_or_default();
    status.next = entries.iter().cloned().collect();
    entries
}

async fn wait_until(at: i64) {
    loop {
        let remaining = at - now_millis();
        if remaining <= 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(remaining.min(60_000) as u64)).await;
    }
}

pub(crate) async fn run(provider: ProviderState, store: Arc<dyn AdminKiroAccountStore>) {
    let mut midnight = next_window(now_millis());
    let mut workers = JoinSet::new();
    loop {
        if now_millis() < midnight {
            // An estimate for the private UI. Never hydrate or query an
            // upstream here. Reconcile the inventory once at midnight.
            load(store.as_ref(), &provider, midnight).await;
            wait_until(midnight).await;
        }
        let entries = load(store.as_ref(), &provider, midnight).await;
        let gap = WINDOW.checked_div(entries.len() as i64).unwrap_or(WINDOW);
        {
            let mut state = STATUS.lock();
            state.refreshed = 0;
            state.failed = 0;
            state.skipped = 0;
        }
        let mut last = None;
        for (name, slot) in entries {
            wait_until(slot).await;
            while workers.try_join_next().is_some() {}
            let now = now_millis();
            STATUS.lock().next.insert(name.clone(), slot + DAY);
            if now >= slot + gap
                || now >= midnight + WINDOW
                || workers.len() >= MAX_IN_FLIGHT
                || !quiet(&provider)
                || last.is_some_and(|at| now - at < gap / 2)
            {
                STATUS.lock().skipped += 1;
                continue;
            }
            last = Some(now);
            let provider = provider.clone();
            workers.spawn(async move {
                let result =
                    tokio::time::timeout(TIMEOUT, refresh_one(&provider, &name, Some(midnight), None))
                        .await;
                let mut status = STATUS.lock();
                match result {
                    Ok(Ok((Outcome::Refreshed, _))) => status.refreshed += 1,
                    Err(_)
                    | Ok(Err(
                        Outcome::Failed
                        | Outcome::Unavailable
                        | Outcome::Suspended
                        | Outcome::Timeout,
                    )) => status.failed += 1,
                    _ => status.skipped += 1,
                }
            });
        }
        while workers.join_next().await.is_some() {}
        midnight = (midnight + DAY).max(next_window(now_millis()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nightly_refresh_yields_to_traffic() {
        assert!(low_traffic(0, 4));
        assert!(!low_traffic(1, 1));
        assert!(!low_traffic(0, 5));
    }

    #[test]
    fn nightly_window_is_in_beijing_and_misses_are_never_replayed_during_the_day() {
        let midnight = 20_000 * DAY - ZONE;
        assert_eq!(next_window(midnight - 1), midnight);
        assert_eq!(next_window(midnight), midnight);
        assert_eq!(next_window(midnight + WINDOW - 1), midnight);
        assert_eq!(next_window(midnight + WINDOW), midnight + DAY);
        assert_eq!(next_window(midnight + DAY / 2), midnight + DAY);
    }

    #[test]
    fn nightly_pass_is_stable_and_spreads_every_eligible_account_once() {
        let mut names = (0..161).map(|i| i.to_string()).collect::<Vec<_>>();
        let plan = slots(names.clone(), DAY);
        names.reverse();
        assert_eq!(plan, slots(names, DAY));
        assert_eq!(plan.len(), 161);
        assert_eq!(plan.iter().map(|(n, _)| n).collect::<HashSet<_>>().len(), 161);
        assert!(plan.windows(2).all(|p| p[1].1 - p[0].1 >= 11_180));
        assert!(plan.iter().all(|(_, t)| (DAY..DAY + WINDOW).contains(t)));
        assert!(slots(Vec::new(), DAY).is_empty());
    }
}
