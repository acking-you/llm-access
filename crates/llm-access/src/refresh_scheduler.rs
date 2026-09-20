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
//!   +---------------+                      | bounded workers     |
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
use tokio::sync::{mpsc, Mutex, Notify};

const DEFAULT_BACKGROUND_REFRESH_WORKERS: usize = 4;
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

    fn set_waker(&self, _waker: Arc<Notify>) {}

    /// Pending explicit refreshes bypass the periodic deadline. Providers keep
    /// them pending until work starts, including while the same task is
    /// running.
    fn urgent_tasks(&self) -> Vec<RefreshTask> {
        Vec::new()
    }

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
    tasks: Arc<[RefreshTask]>,
    refresh_after_ms: i64,
    next_task: usize,
}

#[derive(Default)]
struct SchedulerState {
    // Absolute Unix milliseconds for the next eligible refresh per account.
    next_due_at_ms: HashMap<RefreshTaskKey, i64>,
    // Explicit wakeups may bypass periodic delays, but never a failed-task retry floor.
    retry_not_before_ms: HashMap<RefreshTaskKey, i64>,
    // Protects upstreams and storage from duplicate work while a task is
    // already queued or being refreshed by one worker.
    queued_or_running: HashSet<RefreshTaskKey>,
    // Provider task discovery is intentionally slower than due-task dispatch.
    // The dispatcher scans this in-memory inventory every five seconds while
    // Neon is consulted only on the inventory refresh cadence.
    inventories: HashMap<&'static str, ProviderTaskInventory>,
    next_provider: usize,
}

impl SchedulerState {
    fn claim_if_due(&mut self, task: &RefreshTask, now_ms: i64) -> bool {
        if self.queued_or_running.contains(&task.key)
            || self
                .retry_not_before_ms
                .get(&task.key)
                .is_some_and(|until| *until > now_ms)
        {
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

    fn claim_urgent(&mut self, task: &RefreshTask, now_ms: i64) -> bool {
        if self.queued_or_running.contains(&task.key)
            || self
                .retry_not_before_ms
                .get(&task.key)
                .is_some_and(|until| *until > now_ms)
        {
            return false;
        }
        self.next_due_at_ms.remove(&task.key);
        self.claim_if_due(task, now_ms)
    }

    fn release(&mut self, key: &RefreshTaskKey) {
        self.queued_or_running.remove(key);
    }

    fn complete(&mut self, key: &RefreshTaskKey, next_due_at_ms: i64) {
        self.queued_or_running.remove(key);
        self.next_due_at_ms.insert(key.clone(), next_due_at_ms);
        self.retry_not_before_ms.remove(key);
    }

    fn cached_inventory(&self, provider: &'static str, now_ms: i64) -> Option<Arc<[RefreshTask]>> {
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
        self.retry_not_before_ms.retain(|key, _| {
            key.provider != provider || task_keys.contains(key) || queued_or_running.contains(key)
        });
        let next_task = self
            .inventories
            .get(provider)
            .map_or(0, |inventory| inventory.next_task);
        self.inventories.insert(provider, ProviderTaskInventory {
            tasks: tasks.into(),
            refresh_after_ms,
            next_task,
        });
    }

    fn defer_inventory_reload(
        &mut self,
        provider: &'static str,
        refresh_after_ms: i64,
    ) -> Arc<[RefreshTask]> {
        let inventory = self
            .inventories
            .entry(provider)
            .or_insert_with(|| ProviderTaskInventory {
                tasks: Arc::from([]),
                refresh_after_ms,
                next_task: 0,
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
    let waker = Arc::new(Notify::new());
    for provider in &providers {
        provider.set_waker(waker.clone());
    }
    let (sender, receiver) = mpsc::channel(config.channel_capacity.max(config.worker_count));
    let receiver = Arc::new(Mutex::new(receiver));
    for worker_index in 0..config.worker_count {
        tokio::spawn(refresh_worker_loop(
            worker_index,
            Arc::clone(&receiver),
            Arc::clone(&state),
            waker.clone(),
        ));
    }
    tokio::spawn(dispatcher_loop(
        providers,
        sender,
        state,
        config.dispatch_tick,
        config.inventory_refresh_interval,
        waker,
    ));
}

async fn dispatcher_loop(
    providers: Vec<Arc<dyn RefreshTaskProvider>>,
    sender: mpsc::Sender<QueuedRefreshTask>,
    state: Arc<Mutex<SchedulerState>>,
    dispatch_tick: Duration,
    inventory_refresh_interval: Duration,
    waker: Arc<Notify>,
) {
    loop {
        dispatch_due_tasks_once(&providers, &sender, &state, inventory_refresh_interval).await;
        tokio::select! {
            _ = tokio::time::sleep(dispatch_tick) => {},
            _ = waker.notified() => {},
        }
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
    if providers.is_empty() {
        return;
    }
    // Do not wait for inventory discovery or a previous periodic deadline.
    // The same queued/running set deduplicates both explicit and periodic work.
    for provider in providers {
        for task in provider.urgent_tasks() {
            let mut state = state.lock().await;
            if !state.claim_urgent(&task, now) {
                continue;
            }
            let queued = QueuedRefreshTask {
                provider: provider.clone(),
                task,
            };
            if let Err(error) = sender.try_send(queued) {
                state.release(&error.into_inner().task.key);
                return;
            }
        }
    }
    // Load each inventory once, then borrow its tasks while dispatching. A busy
    // provider must not prevent another provider's discovery or enqueue work.
    let mut inventories = Vec::with_capacity(providers.len());
    for provider in providers {
        inventories.push(provider_tasks(provider, state, inventory_refresh_interval, now).await);
    }
    let (first_provider, mut remaining) = {
        let state = state.lock().await;
        let remaining = providers
            .iter()
            .zip(&inventories)
            .map(|(provider, tasks)| {
                let start = state
                    .inventories
                    .get(provider.name())
                    .map_or(0, |inventory| inventory.next_task % tasks.len().max(1));
                (start..tasks.len()).chain(0..start)
            })
            .collect::<Vec<_>>();
        (state.next_provider % providers.len(), remaining)
    };
    loop {
        let mut queued_any = false;
        for offset in 0..providers.len() {
            let index = (first_provider + offset) % providers.len();
            let provider = &providers[index];
            let tasks = &inventories[index];
            for task_index in remaining[index].by_ref() {
                let task = &tasks[task_index];
                let mut state = state.lock().await;
                if !state.claim_if_due(task, now) {
                    continue;
                }
                let queued = QueuedRefreshTask {
                    provider: Arc::clone(provider),
                    task: task.clone(),
                };
                match sender.try_send(queued) {
                    Ok(()) => {
                        // Resume after the last accepted task/provider, even if
                        // the queue fills with only one free slot next tick.
                        state.next_provider = (index + 1) % providers.len();
                        if let Some(inventory) = state.inventories.get_mut(provider.name()) {
                            inventory.next_task = (task_index + 1) % tasks.len();
                        }
                        queued_any = true;
                        break;
                    },
                    Err(mpsc::error::TrySendError::Full(queued)) => {
                        state.release(&queued.task.key);
                        tracing::debug!("background refresh queue at capacity; resume next tick");
                        return;
                    },
                    Err(mpsc::error::TrySendError::Closed(queued)) => {
                        state.release(&queued.task.key);
                        tracing::warn!("background refresh queue closed");
                        return;
                    },
                }
            }
        }
        if !queued_any {
            return;
        }
    }
}

async fn provider_tasks(
    provider: &Arc<dyn RefreshTaskProvider>,
    state: &Arc<Mutex<SchedulerState>>,
    inventory_refresh_interval: Duration,
    now_ms: i64,
) -> Arc<[RefreshTask]> {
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
                .replace_inventory(provider_name, tasks, refresh_after_ms);
            tracing::info!(
                provider = provider_name,
                account_count,
                elapsed_ms = started_at.elapsed().as_millis() as u64,
                refresh_after_ms,
                "reloaded background refresh task inventory"
            );
            state.lock().await.inventories[provider_name].tasks.clone()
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
    waker: Arc<Notify>,
) {
    loop {
        let Some(job) = receive_next_job(&receiver).await else {
            return;
        };
        let key = job.task.key.clone();
        let result = job.provider.refresh_task(&job.task).await;
        if let Err(err) = &result {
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
        let finished_at = now_ms();
        let next_due = finished_at.saturating_add(duration_ms(delay));
        {
            let mut state = state.lock().await;
            state.complete(&key, next_due);
            if result.is_err() {
                state.retry_not_before_ms.insert(
                    key.clone(),
                    finished_at.saturating_add(duration_ms(DEFAULT_DISPATCH_TICK)),
                );
            }
        }
        // Also retries urgent work that arrived during this refresh or while
        // the bounded queue / a provider's concurrency budget was occupied.
        waker.notify_one();
        tracing::debug!(
            worker_index,
            provider = key.provider,
            account_name = %key.account_name,
            next_delay_ms = duration_ms(delay),
            next_due_at_ms = next_due,
            "background refresh task completed"
        );
        // The process collector and mimalloc's normal purge policy reclaim
        // unused pages. Forced collection per account evicts reusable pages
        // and used to run while holding the scheduler's shared state lock.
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
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    struct TestProvider {
        tasks: Vec<RefreshTask>,
        list_count: AtomicUsize,
    }

    #[async_trait]
    impl RefreshTaskProvider for TestProvider {
        fn name(&self) -> &'static str {
            self.tasks.first().map_or("test", |task| task.key.provider)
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
    fn worker_count_allows_small_budgets_and_remains_bounded() {
        assert_eq!(normalize_worker_count(None), 4);
        assert_eq!(normalize_worker_count(Some("4")), 4);
        assert_eq!(normalize_worker_count(Some("32")), 32);
        assert_eq!(normalize_worker_count(Some("64")), 64);
        assert_eq!(normalize_worker_count(Some("1")), 1);
        assert_eq!(normalize_worker_count(Some("0")), 1);
        assert_eq!(normalize_worker_count(Some("invalid")), 4);
        assert_eq!(normalize_worker_count(Some("9999")), 512);
    }

    #[tokio::test]
    async fn explicit_refresh_wakes_dispatcher_and_survives_an_inflight_refresh() {
        use std::sync::{atomic::AtomicBool, OnceLock};
        struct RequestedProvider {
            pending: AtomicBool,
            waker: OnceLock<Arc<Notify>>,
            starts: mpsc::UnboundedSender<()>,
            release: tokio::sync::Semaphore,
        }
        #[async_trait]
        impl RefreshTaskProvider for RequestedProvider {
            fn name(&self) -> &'static str {
                "requested"
            }
            fn set_waker(&self, waker: Arc<Notify>) {
                self.waker.set(waker).expect("once");
            }
            fn urgent_tasks(&self) -> Vec<RefreshTask> {
                if self.pending.load(Ordering::SeqCst) {
                    vec![RefreshTask::new(self.name(), "account")]
                } else {
                    vec![]
                }
            }
            async fn list_tasks(&self) -> anyhow::Result<Vec<RefreshTask>> {
                Ok(vec![])
            }
            async fn refresh_task(&self, _: &RefreshTask) -> anyhow::Result<()> {
                self.pending.store(false, Ordering::SeqCst);
                self.starts.send(()).expect("receiver");
                self.release.acquire().await.expect("permit").forget();
                Ok(())
            }
            async fn next_delay(&self, _: &RefreshTask) -> anyhow::Result<Duration> {
                Ok(Duration::from_secs(3600))
            }
        }
        let (starts, mut started) = mpsc::unbounded_channel();
        let provider = Arc::new(RequestedProvider {
            pending: AtomicBool::new(false),
            waker: OnceLock::new(),
            starts,
            release: tokio::sync::Semaphore::new(0),
        });
        spawn_refresh_scheduler(vec![provider.clone()], RefreshSchedulerConfig {
            worker_count: 2,
            channel_capacity: 2,
            dispatch_tick: Duration::from_secs(3600),
            inventory_refresh_interval: Duration::from_secs(3600),
        });
        // Let the dispatcher enter its one-hour sleep with an empty inventory.
        tokio::task::yield_now().await;
        let wake = || {
            provider.pending.store(true, Ordering::SeqCst);
            provider.waker.get().expect("registered").notify_one();
        };
        wake();
        tokio::time::timeout(Duration::from_secs(1), started.recv())
            .await
            .expect("immediate first refresh")
            .expect("start");
        wake();
        // The pending request must not create concurrent work for the account.
        assert!(tokio::time::timeout(Duration::from_millis(20), started.recv())
            .await
            .is_err());
        provider.release.add_permits(1);
        tokio::time::timeout(Duration::from_secs(1), started.recv())
            .await
            .expect("in-flight request survives completion")
            .expect("start");
        provider.release.add_permits(1);
        assert!(tokio::time::timeout(Duration::from_millis(20), started.recv())
            .await
            .is_err());
        wake();
        tokio::time::timeout(Duration::from_secs(1), started.recv())
            .await
            .expect("bypasses previous one-hour next due")
            .expect("start");
        provider.release.add_permits(1);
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
    async fn urgent_refresh_errors_wait_for_retry_floor_without_blocking_other_accounts() {
        struct FailedProvider;
        #[async_trait]
        impl RefreshTaskProvider for FailedProvider {
            fn name(&self) -> &'static str {
                "failed"
            }
            async fn list_tasks(&self) -> anyhow::Result<Vec<RefreshTask>> {
                Ok(vec![])
            }
            async fn refresh_task(&self, _: &RefreshTask) -> anyhow::Result<()> {
                anyhow::bail!("control storage temporarily unavailable")
            }
            async fn next_delay(&self, _: &RefreshTask) -> anyhow::Result<Duration> {
                Ok(Duration::from_secs(3600))
            }
        }
        let task = RefreshTask::new("failed", "account");
        let state = Arc::new(Mutex::new(SchedulerState::default()));
        let (sender, receiver) = mpsc::channel(1);
        assert!(state.lock().await.claim_urgent(&task, now_ms()));
        sender
            .send(QueuedRefreshTask {
                provider: Arc::new(FailedProvider),
                task: task.clone(),
            })
            .await
            .expect("queued");
        drop(sender);
        refresh_worker_loop(
            0,
            Arc::new(Mutex::new(receiver)),
            state.clone(),
            Arc::new(Notify::new()),
        )
        .await;
        let mut state = state.lock().await;
        let retry_at = state.retry_not_before_ms[&task.key];
        assert!(!state.claim_urgent(&task, retry_at - 1));
        assert!(!state.claim_if_due(&task, retry_at - 1));
        assert!(state.claim_urgent(&RefreshTask::new("failed", "other"), retry_at - 1));
        assert!(state.claim_urgent(&task, retry_at));
        state.complete(&task.key, retry_at + 3_600_000);
        assert!(!state.retry_not_before_ms.contains_key(&task.key));
        assert!(state.claim_urgent(&task, retry_at));
        state.release(&task.key);
        state
            .retry_not_before_ms
            .insert(task.key.clone(), retry_at + 5000);
        state.replace_inventory("failed", vec![], retry_at + 10_000);
        assert!(!state.retry_not_before_ms.contains_key(&task.key));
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
    #[tokio::test]
    async fn saturated_queue_rotates_providers_and_accounts_even_when_work_is_due_again() {
        let a = Arc::new(TestProvider {
            tasks: (0..3)
                .map(|i| RefreshTask::new("a", format!("a-{i}")))
                .collect(),
            list_count: AtomicUsize::new(0),
        });
        let b = Arc::new(TestProvider {
            tasks: (0..3)
                .map(|i| RefreshTask::new("b", format!("b-{i}")))
                .collect(),
            list_count: AtomicUsize::new(0),
        });
        let providers: Vec<Arc<dyn RefreshTaskProvider>> = vec![a.clone(), b.clone()];
        let (sender, mut receiver) = mpsc::channel(1);
        let state = Arc::new(Mutex::new(SchedulerState::default()));
        let mut served = Vec::new();
        for tick in 0..8 {
            dispatch_due_tasks_once_at(
                &providers,
                &sender,
                &state,
                DEFAULT_INVENTORY_REFRESH_INTERVAL,
                1_000 + tick,
            )
            .await;
            let job = receiver.try_recv().expect("one task per tick");
            served.push(job.task.account_name().to_owned());
            // Even immediately due accounts cannot starve their neighbours.
            state.lock().await.complete(&job.task.key, 0);
        }
        assert_eq!(served, ["a-0", "b-0", "a-1", "b-1", "a-2", "b-2", "a-0", "b-0"]);
        assert_eq!(a.list_count.load(Ordering::SeqCst), 1);
        assert_eq!(b.list_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn dispatch_skips_empty_and_not_due_providers_without_blocking_work() {
        let empty: Arc<dyn RefreshTaskProvider> = Arc::new(TestProvider {
            tasks: vec![],
            list_count: AtomicUsize::new(0),
        });
        let waiting_task = RefreshTask::new("waiting", "later");
        let waiting: Arc<dyn RefreshTaskProvider> = Arc::new(TestProvider {
            tasks: vec![waiting_task.clone()],
            list_count: AtomicUsize::new(0),
        });
        let due: Arc<dyn RefreshTaskProvider> = Arc::new(TestProvider {
            tasks: vec![RefreshTask::new("due", "ready")],
            list_count: AtomicUsize::new(0),
        });
        let state = Arc::new(Mutex::new(SchedulerState::default()));
        state.lock().await.complete(&waiting_task.key, 10_000);
        let (sender, mut receiver) = mpsc::channel(4);
        dispatch_due_tasks_once_at(
            &[empty, waiting, due],
            &sender,
            &state,
            DEFAULT_INVENTORY_REFRESH_INTERVAL,
            1_000,
        )
        .await;
        assert_eq!(
            receiver
                .try_recv()
                .expect("due task should be queued")
                .task
                .account_name(),
            "ready"
        );
        assert!(receiver.try_recv().is_err());
    }

    #[test]
    fn cached_inventory_shares_task_storage_and_keeps_old_snapshot_alive_on_reload() {
        let mut state = SchedulerState::default();
        state.replace_inventory("test", vec![RefreshTask::new("test", "old")], 60_000);
        let first = state
            .cached_inventory("test", 1_000)
            .expect("first inventory snapshot");
        let second = state
            .cached_inventory("test", 2_000)
            .expect("cached inventory snapshot");
        assert!(Arc::ptr_eq(&first, &second));
        state.replace_inventory("test", vec![RefreshTask::new("test", "new")], 120_000);
        assert_eq!(first[0].account_name(), "old");
        assert_eq!(
            state
                .cached_inventory("test", 60_000)
                .expect("replacement inventory snapshot")[0]
                .account_name(),
            "new"
        );
    }
    #[tokio::test]
    async fn worker_budget_bounds_live_refreshes_and_releases_failed_tasks() {
        struct BlockingProvider {
            started: mpsc::UnboundedSender<()>,
            release: tokio::sync::Semaphore,
        }
        #[async_trait]
        impl RefreshTaskProvider for BlockingProvider {
            fn name(&self) -> &'static str {
                "blocking"
            }
            async fn list_tasks(&self) -> anyhow::Result<Vec<RefreshTask>> {
                Ok(vec![])
            }
            async fn refresh_task(&self, _: &RefreshTask) -> anyhow::Result<()> {
                self.started.send(()).expect("test receiver remains open");
                self.release
                    .acquire()
                    .await
                    .expect("test semaphore remains open")
                    .forget();
                anyhow::bail!("controlled upstream failure")
            }
            async fn next_delay(&self, _: &RefreshTask) -> anyhow::Result<Duration> {
                anyhow::bail!("controlled config failure")
            }
        }
        let (started, mut starts) = mpsc::unbounded_channel();
        let provider = Arc::new(BlockingProvider {
            started,
            release: tokio::sync::Semaphore::new(0),
        });
        let (sender, receiver) = mpsc::channel(4);
        let receiver = Arc::new(Mutex::new(receiver));
        let state = Arc::new(Mutex::new(SchedulerState::default()));
        for i in 0..4 {
            let task = RefreshTask::new("blocking", format!("account-{i}"));
            assert!(state.lock().await.claim_if_due(&task, now_ms()));
            sender
                .try_send(QueuedRefreshTask {
                    provider: provider.clone(),
                    task,
                })
                .expect("queue has room for all four tasks");
        }
        drop(sender);
        let workers = (0..2)
            .map(|i| {
                tokio::spawn(refresh_worker_loop(
                    i,
                    receiver.clone(),
                    state.clone(),
                    Arc::new(Notify::new()),
                ))
            })
            .collect::<Vec<_>>();
        starts.recv().await.expect("worker should start");
        starts.recv().await.expect("worker should start");
        assert!(starts.try_recv().is_err());
        assert_eq!(receiver.lock().await.len(), 2);
        let before = now_ms();
        provider.release.add_permits(4);
        for worker in workers {
            tokio::time::timeout(Duration::from_secs(2), worker)
                .await
                .expect("workers finish within deadline")
                .expect("worker should not panic");
        }
        let state = state.lock().await;
        assert!(state.queued_or_running.is_empty());
        assert_eq!(state.next_due_at_ms.len(), 4);
        assert!(state
            .next_due_at_ms
            .values()
            .all(|due| *due >= before + duration_ms(FALLBACK_REFRESH_DELAY)));
    }
}
