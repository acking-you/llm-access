use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    RwLock,
};

use llm_access_core::store::AdminRuntimeConfig;

use super::*;

#[derive(Default)]
struct Config {
    value: RwLock<AdminRuntimeConfig>,
    unavailable: AtomicBool,
    transient_failures: AtomicUsize,
    slow_once: AtomicBool,
    calls: AtomicUsize,
}

impl llm_access_core::store::native::AdminConfigStore for Config {
    async fn get_admin_runtime_config(&self) -> anyhow::Result<AdminRuntimeConfig> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if self.slow_once.swap(false, Ordering::Relaxed) {
            tokio::time::sleep(DEADLINE + Duration::from_millis(100)).await;
        }
        if self
            .transient_failures
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| left.checked_sub(1))
            .is_ok()
        {
            anyhow::bail!("transient config failure");
        }
        anyhow::ensure!(!self.unavailable.load(Ordering::Relaxed), "test config unavailable");
        Ok(self.value.read().expect("read config").clone())
    }

    async fn update_admin_runtime_config(
        &self,
        config: AdminRuntimeConfig,
    ) -> anyhow::Result<AdminRuntimeConfig> {
        *self.value.write().expect("write config") = config.clone();
        Ok(config)
    }
}

#[tokio::test]
async fn local_default_limit_rejects_241_and_applies_config_changes() {
    let config = Arc::new(Config::default());
    let limiter = GlobalRequestLimiter::local(config.clone());
    for _ in 0..240 {
        limiter.admit().await.expect("default capacity");
    }
    let response = limiter
        .admit()
        .await
        .expect_err("request 241")
        .into_response();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(response.headers()[header::RETRY_AFTER], "60");
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .expect("error body");
    let body: Value = serde_json::from_slice(&body).expect("JSON error");
    assert_eq!(body["error"]["code"], "global_request_rpm_exceeded");
    config
        .value
        .write()
        .expect("config")
        .global_request_rpm_limit = 241;
    limiter.admit().await.expect("raised limit is immediate");
    config
        .value
        .write()
        .expect("config")
        .global_request_rpm_limit = 1;
    assert_eq!(
        limiter.admit().await.expect_err("lowered limit").status,
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[tokio::test]
async fn unavailable_config_fails_closed_without_consuming_capacity() {
    let config = Arc::new(Config::default());
    config
        .value
        .write()
        .expect("config")
        .global_request_rpm_limit = 1;
    config.unavailable.store(true, Ordering::Relaxed);
    let limiter = GlobalRequestLimiter::local(config.clone());
    let error = limiter.admit().await.expect_err("config failure");
    assert_eq!(error.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error.websocket_event()["error"]["code"], "global_request_limiter_unavailable");
    config.unavailable.store(false, Ordering::Relaxed);
    limiter
        .admit()
        .await
        .expect("failed lookup did not consume a start");
}

async fn shared_pair() -> Option<(Arc<Config>, Arc<GlobalRequestLimiter>, Arc<GlobalRequestLimiter>)>
{
    let Ok(url) = std::env::var("TEST_REDIS_URL") else {
        eprintln!("TEST_REDIS_URL is unset; shared admission integration test skipped");
        return None;
    };
    let cache = RequestCacheConfig {
        url,
        key_prefix: format!("llma:test:admission:{}", uuid::Uuid::new_v4()),
    };
    let config = Arc::new(Config::default());
    let first = GlobalRequestLimiter::connect(Some(cache.clone()), config.clone())
        .await
        .expect("first data plane");
    let second = GlobalRequestLimiter::connect(Some(cache), config.clone())
        .await
        .expect("second data plane");
    Some((config, first, second))
}

async fn assert_liftgate_budget(
    first: Arc<GlobalRequestLimiter>,
    second: Arc<GlobalRequestLimiter>,
) {
    let mut workers = tokio::task::JoinSet::new();
    for n in 0..80 {
        let limiter = if n % 2 == 0 { first.clone() } else { second.clone() };
        workers.spawn(async move { limiter.admit_liftgate().await });
    }
    let mut accepted = 0;
    while let Some(task) = workers.join_next().await {
        match task.expect("admit task") {
            Ok(()) => accepted += 1,
            Err(LiftgateDenial::Full {
                retry_after_ms,
            }) => assert!((1..=60_000).contains(&retry_after_ms)),
            Err(other) => panic!("unexpected denial {other:?}"),
        }
    }
    assert_eq!(accepted, 20);
    first.admit().await.expect("independent ingress budget");
    assert!(matches!(second.admit_liftgate().await, Err(LiftgateDenial::Full { .. })));
}

#[tokio::test]
async fn liftgate_uses_one_fixed_local_window() {
    let limiter = GlobalRequestLimiter::local(Arc::new(Config::default()));
    assert_liftgate_budget(limiter.clone(), limiter).await;
    let limiter = GlobalRequestLimiter::local(Arc::new(Config::default()));
    limiter
        .admit_liftgate_usage_read()
        .await
        .expect("one batch");
    for _ in 1..16 {
        limiter.admit_liftgate().await.expect("foreground");
    }
    assert!(matches!(limiter.admit_liftgate_usage_read().await, Err(LiftgateDenial::Full { .. })));
    for _ in 16..20 {
        limiter
            .admit_liftgate()
            .await
            .expect("reserved foreground capacity");
    }
    assert!(matches!(limiter.admit_liftgate().await, Err(LiftgateDenial::Full { .. })));
}

#[tokio::test]
async fn liftgate_shares_a_distinct_window_between_data_planes() {
    let Some((_, first, second)) = shared_pair().await else { return };
    assert_liftgate_budget(first, second).await;
}

#[tokio::test]
async fn two_data_planes_share_atomic_capacity_and_restart_history() {
    let Some((config, first, second)) = shared_pair().await else { return };
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..8 {
        let limiter = if index % 2 == 0 { first.clone() } else { second.clone() };
        tasks.spawn(async move {
            let mut accepted = 0;
            for _ in 0..60 {
                match limiter.admit().await {
                    Ok(()) => accepted += 1,
                    Err(error) => assert_eq!(error.status, StatusCode::TOO_MANY_REQUESTS),
                }
            }
            accepted
        });
    }
    let mut accepted = 0;
    while let Some(result) = tasks.join_next().await {
        accepted += result.expect("admission task");
    }
    assert_eq!(accepted, 240, "one budget across independent limiter instances");
    let Backend::Shared {
        connection,
        key,
    } = &first.backend
    else {
        panic!("shared backend")
    };
    let mut connection = connection.clone();
    let count: usize = redis::cmd("ZCARD")
        .arg(key)
        .query_async(&mut connection)
        .await
        .expect("count");
    assert_eq!(count, 240, "rejections do not grow memory in Valkey");
    config
        .value
        .write()
        .expect("config")
        .global_request_rpm_limit = 241;
    second
        .admit()
        .await
        .expect("live config applies on another data plane");
    let replacement = GlobalRequestLimiter {
        config,
        backend: Backend::Shared {
            connection,
            key: key.clone(),
        },
        checks: Semaphore::new(64),
    };
    assert_eq!(
        replacement
            .admit()
            .await
            .expect_err("restart retains starts")
            .status,
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[tokio::test]
async fn shared_window_expiry_and_lowered_limit_report_the_correct_wait() {
    let Some((config, limiter, _)) = shared_pair().await else { return };
    config
        .value
        .write()
        .expect("config")
        .global_request_rpm_limit = 1;
    let Backend::Shared {
        connection,
        key,
    } = &limiter.backend
    else {
        panic!("shared backend")
    };
    let mut connection = connection.clone();
    redis::Script::new(
        "local t=redis.call('TIME'); local n=t[1]*1000+math.floor(t[2]/1000); \
         redis.call('ZADD',KEYS[1],n-61000,'expired',n-50000,'a',n-20000,'b',n-10000,'c'); \
         redis.call('PEXPIRE',KEYS[1],60000)",
    )
    .key(key)
    .invoke_async::<()>(&mut connection)
    .await
    .expect("seed window");
    let rejected = limiter.admit().await.expect_err("lowered budget is full");
    assert!(
        (45_000..=50_000).contains(&rejected.retry_after_ms),
        "wait for enough starts to expire: {}",
        rejected.retry_after_ms
    );
    assert_eq!(rejected.websocket_event()["status"], 429);
    let count: usize = redis::cmd("ZCARD")
        .arg(key)
        .query_async(&mut connection)
        .await
        .expect("count");
    assert_eq!(count, 3, "expired start is pruned");
    redis::Script::new(
        "local t=redis.call('TIME'); local n=t[1]*1000+math.floor(t[2]/1000); \
         redis.call('DEL',KEYS[1]); redis.call('ZADD',KEYS[1],n-61000,'expired')",
    )
    .key(key)
    .invoke_async::<()>(&mut connection)
    .await
    .expect("expire all starts");
    limiter.admit().await.expect("expired budget is available");
}

#[tokio::test]
async fn shared_backend_error_never_falls_back_to_a_local_budget() {
    let Some((_, limiter, _)) = shared_pair().await else { return };
    let Backend::Shared {
        connection,
        key,
    } = &limiter.backend
    else {
        panic!("shared backend")
    };
    let mut connection = connection.clone();
    redis::cmd("SET")
        .arg(key)
        .arg("wrong-type")
        .arg("PX")
        .arg(60_000)
        .query_async::<()>(&mut connection)
        .await
        .expect("simulate corrupt shared key");
    let error = limiter
        .admit()
        .await
        .expect_err("backend failure must reject");
    assert_eq!(error.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error.code, "global_request_limiter_unavailable");
}

#[tokio::test]
async fn transient_lookup_failure_retries_without_consuming_extra_capacity() {
    let config = Arc::new(Config::default());
    config
        .value
        .write()
        .expect("config")
        .global_request_rpm_limit = 1;
    config.transient_failures.store(2, Ordering::Relaxed);
    let limiter = GlobalRequestLimiter::local(config.clone());
    limiter.admit().await.expect("third lookup recovers");
    assert_eq!(config.calls.load(Ordering::Relaxed), 3);
    assert_eq!(limiter.admit().await.expect_err("one start").status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(config.calls.load(Ordering::Relaxed), 4, "RPM rejection is not retried");
}

#[tokio::test]
async fn busy_admission_checks_wait_for_a_slot() {
    let limiter = GlobalRequestLimiter::local(Arc::new(Config::default()));
    let held = limiter
        .checks
        .acquire_many(64)
        .await
        .expect("occupy lookups");
    let pending = {
        let limiter = limiter.clone();
        tokio::spawn(async move { limiter.admit().await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!pending.is_finished(), "a busy semaphore should wait, not return 503");
    drop(held);
    pending
        .await
        .expect("admission task")
        .expect("released slot");
}

#[tokio::test]
async fn shared_retry_is_idempotent_even_when_the_last_slot_was_already_reserved() {
    let Some((config, limiter, _)) = shared_pair().await else { return };
    config
        .value
        .write()
        .expect("config")
        .global_request_rpm_limit = 1;
    let request_id = uuid::Uuid::new_v4().to_string();
    limiter
        .admit_inner(&request_id)
        .await
        .expect("lookup")
        .expect("first attempt");
    limiter
        .admit_inner(&request_id)
        .await
        .expect("lookup")
        .expect("lost reply retry");
    let error = limiter
        .admit_inner("another-request")
        .await
        .expect("lookup")
        .expect_err("capacity full");
    assert_eq!(error.status, StatusCode::TOO_MANY_REQUESTS);
    let Backend::Shared {
        connection,
        key,
    } = &limiter.backend
    else {
        panic!("shared")
    };
    let count: usize = redis::cmd("ZCARD")
        .arg(key)
        .query_async(&mut connection.clone())
        .await
        .expect("count");
    assert_eq!(count, 1);
}

#[tokio::test]
async fn timed_out_lookup_recovers_on_the_next_attempt() {
    let config = Arc::new(Config::default());
    config.slow_once.store(true, Ordering::Relaxed);
    let limiter = GlobalRequestLimiter::local(config.clone());
    limiter.admit().await.expect("retry after lookup timeout");
    assert_eq!(config.calls.load(Ordering::Relaxed), 2);
}
