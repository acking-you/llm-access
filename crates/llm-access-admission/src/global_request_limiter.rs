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
use llm_access_valkey::RequestCacheConfig;
use redis::aio::ConnectionManager;
use serde_json::{json, Value};
use tokio::sync::Semaphore;

const DEADLINE: Duration = Duration::from_secs(2);
const MAX_ATTEMPTS: usize = 3;
const RETRY_DELAY: Duration = Duration::from_millis(100);
/// Fixed egress ceiling across all keys, protocols, routes and retries.
pub const LIFTGATE_RPM: u64 = 20;
const LIFTGATE_SCOPE: &str = "liftgate-claude-code";

/// A protected handoff cannot start without a confirmed reservation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiftgateDenial {
    /// This rolling window already contains the maximum number of starts.
    Full {
        /// Earliest time until a slot can expire, in milliseconds.
        retry_after_ms: u64,
    },
    /// The shared counter could not be updated reliably.
    Unavailable,
}
// Redis TIME is shared by all callers; accepted starts survive process
// restarts. Rejections do not grow the set. When a live limit is lowered, wait
// for enough old starts to expire, not merely the first one.
const ADMIT: &str = r#"
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local limit = tonumber(ARGV[1])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - 60000)
-- A timed-out reply may have already consumed this request's slot.
if redis.call('ZSCORE', KEYS[1], ARGV[2]) then return {1, 0} end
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

    /// Reject when the shared limiter cannot make a reliable decision.
    pub fn unavailable() -> Self {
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
        // A busy lookup pool is backpressure, not proof of backend failure.
        // Wait briefly without polling/allocating the request body.
        let _check = match tokio::time::timeout(DEADLINE, self.checks.acquire()).await {
            Ok(Ok(check)) => check,
            _ => {
                tracing::warn!(stage = "queue", "global admission queue timed out");
                return Err(AdmissionRejection::unavailable());
            },
        };
        let request_id = uuid::Uuid::new_v4().to_string();
        for attempt in 1..=MAX_ATTEMPTS {
            match tokio::time::timeout(DEADLINE, self.admit_inner(&request_id)).await {
                Ok(Ok(result)) => {
                    if attempt > 1 {
                        tracing::info!(attempt, %request_id, admitted = result.is_ok(), "global admission recovered");
                    }
                    return result;
                },
                Ok(Err(error)) => {
                    tracing::warn!(attempt, %request_id, %error, "global admission lookup failed")
                },
                Err(_) => tracing::warn!(attempt, %request_id, "global admission lookup timed out"),
            }
            if attempt < MAX_ATTEMPTS {
                tokio::time::sleep(RETRY_DELAY * attempt as u32).await;
            }
        }
        Err(AdmissionRejection::unavailable())
    }

    async fn admit_inner(
        &self,
        request_id: &str,
    ) -> anyhow::Result<Result<(), AdmissionRejection>> {
        // Runtime config is a small shared Valkey cache lookup, not an
        // inventory scan. Saving settings writes through to that cache, so both
        // services see the new budget on their next admission without a process
        // restart.
        let limit = self
            .config
            .get_admin_runtime_config()
            .await
            .context("read global admission runtime configuration")?
            .global_request_rpm_limit;
        anyhow::ensure!((1..=1_000_000).contains(&limit), "invalid global RPM limit");
        self.reserve(None, limit, request_id).await
    }

    /// Deduct one physical Liftgate start just before dispatch. Never wait for
    /// a slot, borrow the ingress budget or fall back to a local counter when
    /// the configured shared cache is unavailable.
    pub async fn admit_liftgate(&self) -> Result<(), LiftgateDenial> {
        self.admit_liftgate_below(LIFTGATE_RPM).await
    }

    /// Read-only usage reconciliation shares the physical start counter.
    /// Leave the final four slots exclusively for foreground requests.
    pub async fn admit_liftgate_usage_read(&self) -> Result<(), LiftgateDenial> {
        self.admit_liftgate_below(LIFTGATE_RPM - 4).await
    }

    async fn admit_liftgate_below(&self, limit: u64) -> Result<(), LiftgateDenial> {
        let request_id = uuid::Uuid::new_v4().to_string();
        let reserve = self.reserve(Some(LIFTGATE_SCOPE), limit, &request_id);
        match tokio::time::timeout(DEADLINE, reserve).await {
            Ok(Ok(Ok(()))) => Ok(()),
            Ok(Ok(Err(rejection))) => Err(LiftgateDenial::Full {
                retry_after_ms: rejection.retry_after_ms,
            }),
            _ => Err(LiftgateDenial::Unavailable),
        }
    }

    async fn reserve(
        &self,
        scope: Option<&str>,
        limit: u64,
        request_id: &str,
    ) -> anyhow::Result<Result<(), AdmissionRejection>> {
        match &self.backend {
            Backend::Local(limiter) => {
                Ok(match limiter.try_reserve(scope.unwrap_or("global"), limit, Instant::now()) {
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
                let scoped_key = scope.map(|name| format!("{key}:{name}"));
                let (admitted, wait): (u8, u64) = redis::Script::new(ADMIT)
                    .key(scoped_key.as_deref().unwrap_or(key))
                    .arg(limit)
                    .arg(request_id)
                    .invoke_async(&mut connection.clone())
                    .await
                    .context("reserve shared global admission slot")?;
                Ok(if admitted == 1 { Ok(()) } else { Err(AdmissionRejection::full(wait)) })
            },
        }
    }
}

#[cfg(test)]
mod tests;
