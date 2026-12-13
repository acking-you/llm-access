//! One typed scheduler owns the refresh deadlines and inventory.
//! Dropping [`run`] cancels discovery and its bounded set of workers.

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    sync::Arc,
    time::Duration,
};

use tokio::{
    task::{Id, JoinSet},
    time::{self, Instant, MissedTickBehavior},
};

const DEFAULT_BACKGROUND_REFRESH_WORKERS: usize = 4;
const MAX_BACKGROUND_REFRESH_WORKERS: usize = 512;
const DEFAULT_DISPATCH_TICK: Duration = Duration::from_secs(5);
const DEFAULT_INVENTORY_REFRESH_INTERVAL: Duration = Duration::from_secs(60);
const MIN_INVENTORY_REFRESH_INTERVAL_SECONDS: u64 = 30;
const MAX_INVENTORY_REFRESH_INTERVAL_SECONDS: u64 = 60 * 60;
const FALLBACK_REFRESH_DELAY: Duration = Duration::from_secs(240);
const BACKGROUND_REFRESH_WORKERS_ENV: &str = "LLM_ACCESS_BACKGROUND_REFRESH_WORKERS";
const INVENTORY_REFRESH_INTERVAL_ENV: &str =
    "LLM_ACCESS_BACKGROUND_REFRESH_INVENTORY_INTERVAL_SECONDS";


/// Provider-specific I/O and scheduling policy.
pub trait RefreshSource: Send + Sync + 'static {
    /// An immutable account snapshot.
    type Target: Send + Sync + 'static;

    /// Stable identity used for deduplication and retaining deadlines on
    /// reload.
    fn key(target: &Self::Target) -> &str;

    /// Return a complete inventory. Errors retain the last successful snapshot.
    fn list_tasks(&self) -> impl Future<Output = anyhow::Result<Vec<Self::Target>>> + Send;

    /// Refresh one account. Failures still respect the retry floor.
    fn refresh_task(&self, task: &Self::Target) -> impl Future<Output = anyhow::Result<()>> + Send;

    /// Reload scheduling policy after each attempt.
    fn next_delay(
        &self,
        task: &Self::Target,
    ) -> impl Future<Output = anyhow::Result<Duration>> + Send;
}

/// Independent bounds for discovery and active work.
#[derive(Debug, Clone, Copy)]
pub struct RefreshSchedulerConfig {
    worker_count: usize,
    inventory_refresh_interval: Duration,
}

impl RefreshSchedulerConfig {
    /// Read and clamp the service's existing background refresh settings.
    pub fn from_env() -> Self {
        Self {
            worker_count: normalize_worker_count(
                std::env::var(BACKGROUND_REFRESH_WORKERS_ENV)
                    .ok()
                    .as_deref(),
            ),
            inventory_refresh_interval: normalize_inventory_refresh_interval(
                std::env::var(INVENTORY_REFRESH_INTERVAL_ENV)
                    .ok()
                    .as_deref(),
            ),
        }
    }
}

enum Deadline {
    Running,
    ReadyAt(Instant),
}

struct Schedule<T> {
    targets: Vec<Arc<T>>,
    next: usize,
    unchecked: usize,
    deadlines: HashMap<String, Deadline>,
}

impl<T> Schedule<T> {
    fn new() -> Self {
        Self {
            targets: Vec::new(),
            next: 0,
            unchecked: 0,
            deadlines: HashMap::new(),
        }
    }

    fn replace(&mut self, targets: Vec<T>, key: impl Fn(&T) -> &str) {
        let current: HashSet<_> = targets.iter().map(key).collect();
        self.deadlines.retain(|name, deadline| {
            matches!(deadline, Deadline::Running) || current.contains(name.as_str())
        });
        self.targets = targets.into_iter().map(Arc::new).collect();
        self.next %= self.targets.len().max(1);
        self.unchecked = self.targets.len();
    }

    // Inspect at most one lap per tick, even when thousands of tasks finish.
    fn claim(&mut self, now: Instant, key: impl Fn(&T) -> &str) -> Option<Arc<T>> {
        while self.unchecked > 0 {
            let target = &self.targets[self.next];
            self.next = (self.next + 1) % self.targets.len();
            self.unchecked -= 1;
            let name = key(target);
            match self.deadlines.get(name) {
                Some(Deadline::Running) => continue,
                Some(Deadline::ReadyAt(due)) if *due > now => continue,
                _ => {},
            }
            self.deadlines.insert(name.to_owned(), Deadline::Running);
            return Some(Arc::clone(target));
        }
        None
    }
}

async fn refresh<P: RefreshSource>(source: Arc<P>, task: Arc<P::Target>) -> Instant {
    let account_name = P::key(&task);
    let result = source.refresh_task(&task).await;
    if let Err(error) = &result {
        tracing::warn!(account_name, %error, "background refresh failed");
    }
    let mut delay = source.next_delay(&task).await.unwrap_or_else(|error| {
        tracing::warn!(account_name, %error, "failed to read refresh interval");
        FALLBACK_REFRESH_DELAY
    });
    if result.is_err() {
        delay = delay.max(DEFAULT_DISPATCH_TICK);
    }
    let now = Instant::now();
    now.checked_add(delay)
        .unwrap_or(now + FALLBACK_REFRESH_DELAY)
}

async fn discover<P: RefreshSource>(source: &P, after: Duration) -> anyhow::Result<Vec<P::Target>> {
    if !after.is_zero() {
        time::sleep(after).await;
    }
    source.list_tasks().await
}

/// Run until cancelled. Discovery I/O never blocks completion of active work.
/// Worker IDs let the scheduler release a claim even when the worker panics.
pub async fn run<P: RefreshSource>(source: P, config: RefreshSchedulerConfig) {
    let source = Arc::new(source);
    let mut schedule = Schedule::new();
    let mut workers = JoinSet::new();
    let mut active = HashMap::<Id, String>::new();
    let mut tick = time::interval(DEFAULT_DISPATCH_TICK);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let discovery = discover(&*source, Duration::ZERO);
    tokio::pin!(discovery);

    loop {
        tokio::select! {
            result = &mut discovery => {
                match result {
                    Ok(tasks) => schedule.replace(tasks, P::key),
                    Err(error) => tracing::warn!(%error, "keeping previous refresh inventory"),
                }
                discovery.set(discover(&*source, config.inventory_refresh_interval));
            }
            _ = tick.tick() => schedule.unchecked = schedule.targets.len(),
            Some(result) = workers.join_next_with_id(), if !workers.is_empty() => {
                let (id, due) = result.unwrap_or_else(|error| {
                    tracing::warn!(%error, "background refresh worker stopped");
                    (error.id(), Instant::now() + FALLBACK_REFRESH_DELAY)
                });
                if let Some(key) = active.remove(&id) {
                    schedule.deadlines.insert(key, Deadline::ReadyAt(due));
                }
            }
        }
        let now = Instant::now();
        while workers.len() < config.worker_count {
            let Some(target) = schedule.claim(now, P::key) else { break };
            let key = P::key(&target).to_owned();
            let id = workers.spawn(refresh(Arc::clone(&source), target)).id();
            active.insert(id, key);
        }
    }
}

fn normalize_worker_count(raw: Option<&str>) -> usize {
    raw.and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(DEFAULT_BACKGROUND_REFRESH_WORKERS)
        .clamp(1, MAX_BACKGROUND_REFRESH_WORKERS)
}

fn normalize_inventory_refresh_interval(raw: Option<&str>) -> Duration {
    let default_seconds = DEFAULT_INVENTORY_REFRESH_INTERVAL.as_secs();
    let seconds = raw
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(default_seconds)
        .clamp(MIN_INVENTORY_REFRESH_INTERVAL_SECONDS, MAX_INVENTORY_REFRESH_INTERVAL_SECONDS);
    Duration::from_secs(seconds)
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saturation_and_reload_preserve_running_and_waiting_accounts() {
        let now = Instant::now();
        let mut schedule = Schedule::new();
        let key = String::as_str;
        let targets = || vec![String::from("a"), String::from("b"), String::from("a")];
        schedule.replace(targets(), key);
        assert_eq!(schedule.claim(now, key).as_deref().map(key), Some("a"));
        schedule.replace(targets(), key);
        assert_eq!(schedule.claim(now, key).as_deref().map(key), Some("b"));
        assert!(schedule.claim(now, key).is_none());
        schedule
            .deadlines
            .insert("a".into(), Deadline::ReadyAt(now + DEFAULT_DISPATCH_TICK));
        schedule.replace(targets(), key);
        assert!(schedule.claim(now, key).is_none());
        schedule.replace(targets(), key);
        assert!(schedule.claim(now + DEFAULT_DISPATCH_TICK, key).is_some());
        schedule.replace(Vec::new(), key);
        assert!(schedule.claim(now, key).is_none());
    }
}
