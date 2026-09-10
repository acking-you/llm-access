use std::sync::{
    atomic::{AtomicBool, Ordering},
    RwLock,
};

use async_trait::async_trait;
use llm_access_core::store::AdminRuntimeConfig;

use super::*;

#[derive(Default)]
struct Config {
    value: RwLock<AdminRuntimeConfig>,
    unavailable: AtomicBool,
}

#[async_trait]
impl AdminConfigStore for Config {
    async fn get_admin_runtime_config(&self) -> anyhow::Result<AdminRuntimeConfig> {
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
