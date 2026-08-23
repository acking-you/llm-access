//! Generic background refresh scheduler for account-scoped maintenance tasks.
//!
//! ```text
//!         tick
//!          |
//!          v
//!   +---------------+       due task        +------------------+
//!   | dispatcher    | --------------------> | bounded channel  |
//!   | list providers|                       +------------------+
//!   +-------+-------+                                |
//!           | dedupe queued/running                  v
//!           v                              +--------------------+
//!   +---------------+                      | 32+ worker tasks    |
//!   | SchedulerState| <------------------- | refresh one account |
//!   +---------------+   next_due update    +--------------------+
//! ```
//!
//! The scheduler owns only timing, de-duplication, and worker fan-out.
//! Provider modules own account listing, refresh execution, and next-delay
//! policy, so Kiro/Codex behavior stays in their respective modules.

use std::{
    any::Any,
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use tokio::sync::{mpsc, Mutex};

const DEFAULT_BACKGROUND_REFRESH_WORKERS: usize = 32;
const MAX_BACKGROUND_REFRESH_WORKERS: usize = 512;
const DEFAULT_DISPATCH_TICK: Duration = Duration::from_secs(5);
const DEFAULT_INVENTORY_REFRESH_INTERVAL: Duration = Duration::from_secs(60);
const MIN_INVENTORY_REFRESH_INTERVAL_SECONDS: u64 = 30;
const MAX_INVENTORY_REFRESH_INTERVAL_SECONDS: u64 = 60 * 60;
const DEFAULT_CHANNEL_MULTIPLIER: usize = 4;
const FALLBACK_REFRESH_DELAY: Duration = Duration::from_secs(240);
const BACKGROUND_REFRESH_WORKERS_ENV: &str = "LLM_ACCESS_BACKGROUND_REFRESH_WORKERS";
const INVENTORY_REFRESH_INTERVAL_ENV: &str =
    "LLM_ACCESS_BACKGROUND_REFRESH_INVENTORY_INTERVAL_SECONDS";

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct RefreshTaskKey {
    provider: &'static str,
    account_name: String,
}

impl RefreshTaskKey {
    fn new(provider: &'static str, account_name: impl Into<String>) -> Self {
        Self {
            provider,
            account_name: account_name.into(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct RefreshTask {
    key: RefreshTaskKey,
    payload: Arc<dyn Any + Send + Sync>,
}

impl RefreshTask {
    #[cfg(test)]
    pub(crate) fn new(provider: &'static str, account_name: impl Into<String>) -> Self {
        Self {
            key: RefreshTaskKey::new(provider, account_name),
            payload: Arc::new(()),
        }
    }

    pub(crate) fn with_payload<T>(
        provider: &'static str,
        account_name: impl Into<String>,
        payload: T,
    ) -> Self
    where
        T: Any + Send + Sync,
    {
        Self {
            key: RefreshTaskKey::new(provider, account_name),
            payload: Arc::new(payload),
        }
    }

    pub(crate) fn payload<T: Any>(&self) -> Option<&T> {
        self.payload.downcast_ref::<T>()
    }

    pub(crate) fn account_name(&self) -> &str {
        &self.key.account_name
    }
}

#[async_trait]
pub(crate) trait RefreshTaskProvider: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    async fn list_tasks(&self) -> anyhow::Result<Vec<RefreshTask>>;

    async fn refresh_task(&self, task: &RefreshTask) -> anyhow::Result<()>;

    async fn next_delay(&self, task: &RefreshTask) -> anyhow::Result<Duration>;
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct RefreshSchedulerConfig {
    worker_count: usize,
    channel_capacity: usize,
    dispatch_tick: Duration,
    inventory_refresh_interval: Duration,
}

impl RefreshSchedulerConfig {
    pub(crate) fn from_env() -> Self {
        let worker_count = normalize_worker_count(
            std::env::var(BACKGROUND_REFRESH_WORKERS_ENV)
                .ok()
                .as_deref(),
        );
        Self {
            worker_count,
            channel_capacity: worker_count * DEFAULT_CHANNEL_MULTIPLIER,
            dispatch_tick: DEFAULT_DISPATCH_TICK,
            inventory_refresh_interval: normalize_inventory_refresh_interval(
                std::env::var(INVENTORY_REFRESH_INTERVAL_ENV)
                    .ok()
                    .as_deref(),
            ),
        }
    }
}

#[derive(Clone)]
struct ProviderTaskInventory {
    tasks: Vec<RefreshTask>,
    refresh_after_ms: i64,
}

#[derive(Default)]
struct SchedulerState {
    // Absolute Unix milliseconds for the next eligible refresh per account.
    next_due_at_ms: HashMap<RefreshTaskKey, i64>,
    // Protects upstreams and storage from duplicate work while a task is
    // already queued or being refreshed by one worker.
    queued_or_running: HashSet<RefreshTaskKey>,
    // Provider task discovery is intentionally slower than due-task dispatch.
    // The dispatcher scans this in-memory inventory every five seconds while
    // Neon is consulted only on the inventory refresh cadence.
    inventories: HashMap<&'static str, ProviderTaskInventory>,
}

impl SchedulerState {
    fn claim_if_due(&mut self, task: &RefreshTask, now_ms: i64) -> bool {
        if self.queued_or_running.contains(&task.key) {
            return false;
        }
        if self
            .next_due_at_ms
            .get(&task.key)
            .is_some_and(|next_due| *next_due > now_ms)
        {
            return false;
        }
        self.queued_or_running.insert(task.key.clone())
    }

    fn release(&mut self, key: &RefreshTaskKey) {
        self.queued_or_running.remove(key);
    }

    fn complete(&mut self, key: &RefreshTaskKey, next_due_at_ms: i64) {
        self.queued_or_running.remove(key);
        self.next_due_at_ms.insert(key.clone(), next_due_at_ms);
    }

    fn cached_inventory(&self, provider: &'static str, now_ms: i64) -> Option<Vec<RefreshTask>> {
        self.inventories
            .get(provider)
            .filter(|inventory| inventory.refresh_after_ms > now_ms)
            .map(|inventory| inventory.tasks.clone())
    }

    fn replace_inventory(
        &mut self,
        provider: &'static str,
        tasks: Vec<RefreshTask>,
        refresh_after_ms: i64,
    ) {
        let task_keys = tasks
            .iter()
            .map(|task| task.key.clone())
            .collect::<HashSet<_>>();
        let queued_or_running = &self.queued_or_running;
        self.next_due_at_ms.retain(|key, _| {
            key.provider != provider || task_keys.contains(key) || queued_or_running.contains(key)
        });
        self.inventories.insert(provider, ProviderTaskInventory {
            tasks,
            refresh_after_ms,
        });
    }

    fn defer_inventory_reload(
        &mut self,
        provider: &'static str,
        refresh_after_ms: i64,
    ) -> Vec<RefreshTask> {
        let inventory = self
            .inventories
            .entry(provider)
            .or_insert_with(|| ProviderTaskInventory {
                tasks: Vec::new(),
                refresh_after_ms,
            });
        inventory.refresh_after_ms = refresh_after_ms;
        inventory.tasks.clone()
    }
}

struct QueuedRefreshTask {
    provider: Arc<dyn RefreshTaskProvider>,
    task: RefreshTask,
}

pub(crate) fn spawn_refresh_scheduler(
    providers: Vec<Arc<dyn RefreshTaskProvider>>,
    config: RefreshSchedulerConfig,
) {
    if providers.is_empty() {
        tracing::warn!("background refresh scheduler has no providers");
        return;
    }
    tracing::info!(
        worker_count = config.worker_count,
        channel_capacity = config.channel_capacity,
        dispatch_tick_ms = config.dispatch_tick.as_millis() as u64,
        inventory_refresh_interval_ms = config.inventory_refresh_interval.as_millis() as u64,
        "starting background refresh scheduler"
    );
    let state = Arc::new(Mutex::new(SchedulerState::default()));
    let (sender, receiver) = mpsc::channel(config.channel_capacity.max(config.worker_count));
    let receiver = Arc::new(Mutex::new(receiver));
    for worker_index in 0..config.worker_count {
        tokio::spawn(refresh_worker_loop(worker_index, Arc::clone(&receiver), Arc::clone(&state)));
    }
    tokio::spawn(dispatcher_loop(
        providers,
        sender,
        state,
        config.dispatch_tick,
        config.inventory_refresh_interval,
    ));
}

async fn dispatcher_loop(
    providers: Vec<Arc<dyn RefreshTaskProvider>>,
    sender: mpsc::Sender<QueuedRefreshTask>,
    state: Arc<Mutex<SchedulerState>>,
    dispatch_tick: Duration,
    inventory_refresh_interval: Duration,
) {
    loop {
        dispatch_due_tasks_once(&providers, &sender, &state, inventory_refresh_interval).await;
        tokio::time::sleep(dispatch_tick).await;
    }
}

async fn dispatch_due_tasks_once(
    providers: &[Arc<dyn RefreshTaskProvider>],
    sender: &mpsc::Sender<QueuedRefreshTask>,
    state: &Arc<Mutex<SchedulerState>>,
    inventory_refresh_interval: Duration,
) {
    dispatch_due_tasks_once_at(providers, sender, state, inventory_refresh_interval, now_ms())
        .await;
}

async fn dispatch_due_tasks_once_at(
    providers: &[Arc<dyn RefreshTaskProvider>],
    sender: &mpsc::Sender<QueuedRefreshTask>,
    state: &Arc<Mutex<SchedulerState>>,
    inventory_refresh_interval: Duration,
    now: i64,
) {
    for provider in providers {
        let mut queued_count = 0usize;
        let mut skipped_count = 0usize;
        let tasks = provider_tasks(provider, state, inventory_refresh_interval, now).await;
        let listed_count = tasks.len();
        for task in tasks {
            let claimed = {
                let mut state = state.lock().await;
                state.claim_if_due(&task, now)
            };
            if !claimed {
                skipped_count += 1;
                continue;
            }
            let queued = QueuedRefreshTask {
                provider: Arc::clone(provider),
                task,
            };
            match sender.try_send(queued) {
                Ok(()) => {
                    queued_count += 1;
                },
                Err(mpsc::error::TrySendError::Full(queued)) => {
                    let key = queued.task.key.clone();
                    let mut state = state.lock().await;
                    state.release(&key);
                    skipped_count += 1;
                    tracing::debug!(
                        provider = key.provider,
                        account_name = %key.account_name,
                        listed_count,
                        queued_count,
                        skipped_count,
                        "background refresh queue reached capacity; remaining due tasks will retry on the next tick"
                    );
                    return;
                },
                Err(mpsc::error::TrySendError::Closed(queued)) => {
                    let key = queued.task.key.clone();
                    let mut state = state.lock().await;
                    state.release(&key);
                    tracing::warn!(
                        provider = key.provider,
                        account_name = %key.account_name,
                        "background refresh queue closed; dispatcher cannot enqueue more tasks"
                    );
                    return;
                },
            }
        }
        tracing::debug!(
            provider = provider.name(),
            listed_count,
            queued_count,
            skipped_count,
            "background refresh dispatch tick completed for provider"
        );
    }
}

async fn provider_tasks(
    provider: &Arc<dyn RefreshTaskProvider>,
    state: &Arc<Mutex<SchedulerState>>,
    inventory_refresh_interval: Duration,
    now_ms: i64,
) -> Vec<RefreshTask> {
    let provider_name = provider.name();
    if let Some(tasks) = state.lock().await.cached_inventory(provider_name, now_ms) {
        return tasks;
    }

    let started_at = std::time::Instant::now();
    let refresh_after_ms = now_ms.saturating_add(duration_ms(inventory_refresh_interval));
    match provider.list_tasks().await {
        Ok(tasks) => {
            let account_count = tasks.len();
            state
                .lock()
                .await
                .replace_inventory(provider_name, tasks.clone(), refresh_after_ms);
            tracing::info!(
                provider = provider_name,
                account_count,
                elapsed_ms = started_at.elapsed().as_millis() as u64,
                refresh_after_ms,
                "reloaded background refresh task inventory"
            );
            tasks
        },
        Err(err) => {
            let tasks = state
                .lock()
                .await
                .defer_inventory_reload(provider_name, refresh_after_ms);
            tracing::warn!(
                provider = provider_name,
                cached_account_count = tasks.len(),
                refresh_after_ms,
                "failed to reload background refresh task inventory: {err:#}"
            );
            tasks
        },
    }
}

async fn refresh_worker_loop(
    worker_index: usize,
    receiver: Arc<Mutex<mpsc::Receiver<QueuedRefreshTask>>>,
    state: Arc<Mutex<SchedulerState>>,
) {
    loop {
        let Some(job) = receive_next_job(&receiver).await else {
            return;
        };
        let key = job.task.key.clone();
        if let Err(err) = job.provider.refresh_task(&job.task).await {
            tracing::warn!(
                worker_index,
                provider = key.provider,
                account_name = %key.account_name,
                "background refresh task failed: {err:#}"
            );
        }
        let delay = job
            .provider
            .next_delay(&job.task)
            .await
            .unwrap_or_else(|err| {
                tracing::warn!(
                    worker_index,
                    provider = key.provider,
                    account_name = %key.account_name,
                    "failed to load background refresh delay: {err:#}"
                );
                FALLBACK_REFRESH_DELAY
            });
        let next_due = now_ms().saturating_add(duration_ms(delay));
        let mut state = state.lock().await;
        state.complete(&key, next_due);
        tracing::debug!(
            worker_index,
            provider = key.provider,
            account_name = %key.account_name,
            next_delay_ms = duration_ms(delay),
            next_due_at_ms = next_due,
            "background refresh task completed"
        );
        crate::allocator::collect_process_allocator();
    }
}

async fn receive_next_job(
    receiver: &Arc<Mutex<mpsc::Receiver<QueuedRefreshTask>>>,
) -> Option<QueuedRefreshTask> {
    let mut receiver = receiver.lock().await;
    receiver.recv().await
}

fn duration_ms(duration: Duration) -> i64 {
    duration.as_millis().min(i64::MAX as u128) as i64
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

fn normalize_worker_count(raw: Option<&str>) -> usize {
    raw.and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(DEFAULT_BACKGROUND_REFRESH_WORKERS)
        .clamp(DEFAULT_BACKGROUND_REFRESH_WORKERS, MAX_BACKGROUND_REFRESH_WORKERS)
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
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    struct TestProvider {
        tasks: Vec<RefreshTask>,
        list_count: AtomicUsize,
    }

    #[async_trait]
    impl RefreshTaskProvider for TestProvider {
        fn name(&self) -> &'static str {
            "test"
        }

        async fn list_tasks(&self) -> anyhow::Result<Vec<RefreshTask>> {
            self.list_count.fetch_add(1, Ordering::SeqCst);
            Ok(self.tasks.clone())
        }

        async fn refresh_task(&self, _task: &RefreshTask) -> anyhow::Result<()> {
            Ok(())
        }

        async fn next_delay(&self, _task: &RefreshTask) -> anyhow::Result<Duration> {
            Ok(Duration::from_secs(30))
        }
    }

    #[test]
    fn worker_count_defaults_to_at_least_32() {
        assert_eq!(normalize_worker_count(None), 32);
        assert_eq!(normalize_worker_count(Some("4")), 32);
        assert_eq!(normalize_worker_count(Some("32")), 32);
        assert_eq!(normalize_worker_count(Some("64")), 64);
    }

    #[test]
    fn inventory_refresh_interval_defaults_to_one_minute_and_is_bounded() {
        assert_eq!(normalize_inventory_refresh_interval(None), Duration::from_secs(60));
        assert_eq!(normalize_inventory_refresh_interval(Some("5")), Duration::from_secs(30));
        assert_eq!(normalize_inventory_refresh_interval(Some("120")), Duration::from_secs(120));
        assert_eq!(normalize_inventory_refresh_interval(Some("7200")), Duration::from_secs(3600));
    }

    #[test]
    fn scheduler_state_deduplicates_queued_or_running_tasks_until_next_due() {
        let mut state = SchedulerState::default();
        let task = RefreshTask::new("kiro", "kiro-a");

        assert!(state.claim_if_due(&task, 1_000));
        assert!(!state.claim_if_due(&task, 1_000));

        state.complete(&task.key, 1_500);
        assert!(!state.claim_if_due(&task, 1_499));
        assert!(state.claim_if_due(&task, 1_500));
    }

    #[tokio::test]
    async fn full_queue_releases_task_for_next_tick_retry() {
        let due_task = RefreshTask::new("test", "due-account");
        let provider: Arc<dyn RefreshTaskProvider> = Arc::new(TestProvider {
            tasks: vec![due_task.clone()],
            list_count: AtomicUsize::new(0),
        });
        let (sender, _receiver) = mpsc::channel(1);
        assert!(sender
            .try_send(QueuedRefreshTask {
                provider: Arc::clone(&provider),
                task: RefreshTask::new("test", "already-queued"),
            })
            .is_ok());
        let state = Arc::new(Mutex::new(SchedulerState::default()));

        dispatch_due_tasks_once(&[provider], &sender, &state, DEFAULT_INVENTORY_REFRESH_INTERVAL)
            .await;

        let mut state = state.lock().await;
        assert!(state.claim_if_due(&due_task, now_ms()));
    }

    #[tokio::test]
    async fn dispatcher_reuses_inventory_until_refresh_interval_expires() {
        let provider = Arc::new(TestProvider {
            tasks: vec![RefreshTask::new("test", "account-a")],
            list_count: AtomicUsize::new(0),
        });
        let provider_trait: Arc<dyn RefreshTaskProvider> = provider.clone();
        let (sender, _receiver) = mpsc::channel(4);
        let state = Arc::new(Mutex::new(SchedulerState::default()));
        let interval = Duration::from_secs(60);

        dispatch_due_tasks_once_at(
            &[Arc::clone(&provider_trait)],
            &sender,
            &state,
            interval,
            1_000,
        )
        .await;
        dispatch_due_tasks_once_at(
            &[Arc::clone(&provider_trait)],
            &sender,
            &state,
            interval,
            6_000,
        )
        .await;
        assert_eq!(provider.list_count.load(Ordering::SeqCst), 1);

        dispatch_due_tasks_once_at(&[provider_trait], &sender, &state, interval, 61_000).await;
        assert_eq!(provider.list_count.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn replacing_inventory_keeps_due_times_for_existing_accounts_and_prunes_removed_accounts() {
        let mut state = SchedulerState::default();
        let kept = RefreshTask::new("kiro", "kept");
        let removed = RefreshTask::new("kiro", "removed");
        state.next_due_at_ms.insert(kept.key.clone(), 10_000);
        state.next_due_at_ms.insert(removed.key.clone(), 20_000);

        state.replace_inventory("kiro", vec![kept.clone()], 60_000);

        assert_eq!(state.next_due_at_ms.get(&kept.key), Some(&10_000));
        assert!(!state.next_due_at_ms.contains_key(&removed.key));
    }

    #[test]
    fn failed_inventory_reload_keeps_last_successful_tasks() {
        let mut state = SchedulerState::default();
        let task = RefreshTask::new("kiro", "account-a");
        state.replace_inventory("kiro", vec![task.clone()], 60_000);

        let cached = state.defer_inventory_reload("kiro", 120_000);

        assert_eq!(cached.len(), 1);
        assert_eq!(cached[0].key, task.key);
        assert_eq!(state.inventories["kiro"].refresh_after_ms, 120_000);
    }
}
