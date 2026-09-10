//! Admission before request-body reads. Valkey shares one rolling minute across
//! data planes; deployments without a request cache use one process-local pool.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Context;
use axum::{
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use llm_access_core::{rpm_limiter::RpmLimiter, store::AdminConfigStore};
use llm_access_store::request_cache::RequestCacheConfig;
use redis::aio::ConnectionManager;
use serde_json::{json, Value};
use tokio::sync::Semaphore;

const DEADLINE: Duration = Duration::from_secs(2);
// Redis TIME is shared by all callers; accepted starts survive process
// restarts. Rejections do not grow the set. When a live limit is lowered, wait
// for enough old starts to expire, not merely the first one.
const ADMIT: &str = r#"
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local limit = tonumber(ARGV[1])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - 60000)
local count = redis.call('ZCARD', KEYS[1])
if count >= limit then
    local oldest = redis.call('ZRANGE', KEYS[1], count - limit, count - limit, 'WITHSCORES')
    return {0, math.max(1, tonumber(oldest[2]) + 60000 - now)}
end
redis.call('ZADD', KEYS[1], now, ARGV[2])
redis.call('PEXPIRE', KEYS[1], 60000)
return {1, 0}
"#;

enum Backend {
    Local(RpmLimiter),
    Shared { connection: ConnectionManager, key: String },
}

/// A single inference budget, shared by all keys and providers. Internal HTTP
/// inference calls consume capacity too, because they also allocate/parse
/// bodies.
pub struct GlobalRequestLimiter {
    config: Arc<dyn AdminConfigStore>,
    backend: Backend,
    checks: Semaphore,
}

/// Early admission failure, with the same error shape for HTTP and WebSocket.
#[derive(Debug)]
pub struct AdmissionRejection {
    status: StatusCode,
    code: &'static str,
    message: &'static str,
    retry_after_ms: u64,
}

impl AdmissionRejection {
    fn full(retry_after_ms: u64) -> Self {
        Self {
            status: StatusCode::TOO_MANY_REQUESTS,
            code: "global_request_rpm_exceeded",
            message: "Global inference request rate limit exceeded",
            retry_after_ms,
        }
    }

    fn unavailable() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "global_request_limiter_unavailable",
            message: "Global inference admission is temporarily unavailable",
            retry_after_ms: 1000,
        }
    }

    fn error(&self) -> Value {
        json!({"type": if self.status == StatusCode::TOO_MANY_REQUESTS { "rate_limit_error" } else { "overloaded_error" },
            "code": self.code, "message": self.message})
    }

    /// Rate-limit event sent before parsing a rejected WebSocket text frame.
    pub fn websocket_event(&self) -> Value {
        json!({"type":"error", "status":self.status.as_u16(), "error":self.error(),
            "headers":{"retry-after":self.retry_after_ms.div_ceil(1000).max(1).to_string()}})
    }
}

impl IntoResponse for AdmissionRejection {
    fn into_response(self) -> Response {
        (
            self.status,
            [
                (header::RETRY_AFTER, self.retry_after_ms.div_ceil(1000).max(1).to_string()),
                (header::CACHE_CONTROL, "no-store".to_owned()),
            ],
            Json(json!({"type":"error", "error":self.error()})),
        )
            .into_response()
    }
}

impl GlobalRequestLimiter {
    /// Explicit standalone/local backend. Never used as a Redis failure
    /// fallback.
    pub fn local(config: Arc<dyn AdminConfigStore>) -> Arc<Self> {
        Arc::new(Self {
            config,
            backend: Backend::Local(RpmLimiter::default()),
            checks: Semaphore::new(64),
        })
    }

    /// Connect to the same Valkey namespace used by the deployment's runtime
    /// config cache. Configured-but-unavailable Valkey fails startup/admission.
    pub async fn connect(
        cache: Option<RequestCacheConfig>,
        config: Arc<dyn AdminConfigStore>,
    ) -> anyhow::Result<Arc<Self>> {
        let Some(cache) = cache else {
            return Ok(Self::local(config));
        };
        let client =
            redis::Client::open(cache.url).context("invalid global admission cache URL")?;
        let connection = tokio::time::timeout(DEADLINE, ConnectionManager::new(client))
            .await
            .context("global admission cache connection timed out")?
            .context("connect global admission cache")?;
        Ok(Arc::new(Self {
            config,
            backend: Backend::Shared {
                connection,
                key: format!("{}:global-request-rpm:v1", cache.key_prefix),
            },
            checks: Semaphore::new(64),
        }))
    }

    /// Count an ingress start before body polling, JSON parsing,
    /// authentication, routing or usage capture. Rejected requests have no
    /// usage body to retain.
    pub async fn admit(&self) -> Result<(), AdmissionRejection> {
        let _check = self
            .checks
            .try_acquire()
            .map_err(|_| AdmissionRejection::unavailable())?;
        match tokio::time::timeout(DEADLINE, self.admit_inner()).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) | Err(_) => Err(AdmissionRejection::unavailable()),
        }
    }

    async fn admit_inner(&self) -> anyhow::Result<Result<(), AdmissionRejection>> {
        // Runtime config is a small shared Valkey cache lookup, not an inventory
        // scan. Saving settings writes through to that cache, so both services
        // see the new budget on their next admission without a process restart.
        let limit = self
            .config
            .get_admin_runtime_config()
            .await?
            .global_request_rpm_limit;
        anyhow::ensure!((1..=1_000_000).contains(&limit), "invalid global RPM limit");
        match &self.backend {
            Backend::Local(limiter) => {
                Ok(match limiter.try_reserve("global", limit, Instant::now()) {
                    Ok(reservation) => {
                        reservation.commit();
                        Ok(())
                    },
                    Err(rejection) => {
                        Err(AdmissionRejection::full(rejection.retry_after.as_millis() as u64))
                    },
                })
            },
            Backend::Shared {
                connection,
                key,
            } => {
                let (admitted, wait): (u8, u64) = redis::Script::new(ADMIT)
                    .key(key)
                    .arg(limit)
                    .arg(uuid::Uuid::new_v4().to_string())
                    .invoke_async(&mut connection.clone())
                    .await?;
                Ok(if admitted == 1 { Ok(()) } else { Err(AdmissionRejection::full(wait)) })
            },
        }
    }
}

#[cfg(test)]
mod tests;
