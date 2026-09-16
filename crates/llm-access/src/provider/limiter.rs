//! Per-key/account request limiter, permits, and Codex account cooldowns.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{http::StatusCode, response::Response};
use llm_access_core::store::AuthenticatedKey;

use super::{
    errors::codex_surface_error_response_with_code, kiro_error::kiro_json_error, ActiveCooldown,
    AnthropicChannelCooldowns, CodexAccountCooldowns, LimitPermit, LimitRejection, RequestLimiter,
    CODEX_MAX_REQUEST_PATH_COOLDOWN,
};

impl Drop for LimitPermit {
    fn drop(&mut self) {
        // Roll back unsent RPM before waking the next waiter.
        drop(self.codex_rpm.take());
        let Ok(mut scopes) = self.limiter.scopes.lock() else {
            return;
        };
        if let Some(scope) = scopes.get_mut(&self.scope) {
            scope.in_flight = scope.in_flight.saturating_sub(1);
        }
        drop(scopes);
        self.limiter.codex_queue.capacity_changed().notify_waiters();
    }
}
impl RequestLimiter {
    /// Try to acquire one request slot for a stable key or account scope.
    pub fn try_acquire(
        self: &Arc<Self>,
        scope: String,
        max_concurrency: Option<u64>,
        min_start_interval_ms: Option<u64>,
    ) -> Result<LimitPermit, LimitRejection> {
        let max_concurrency = max_concurrency.filter(|value| *value > 0);
        let min_interval = min_start_interval_ms
            .filter(|value| *value > 0)
            .map(Duration::from_millis);
        let mut scopes = self.scopes.lock().expect("request limiter mutex poisoned");
        let state = scopes.entry(scope.clone()).or_default();
        let concurrency_ready = max_concurrency
            .map(|limit| state.in_flight < limit)
            .unwrap_or(true);
        let elapsed_since_last_start = state.last_start.map(|last_start| last_start.elapsed());
        let interval_wait = min_interval.and_then(|interval| {
            elapsed_since_last_start.and_then(|elapsed| interval.checked_sub(elapsed))
        });
        if concurrency_ready && interval_wait.is_none() {
            state.in_flight = state.in_flight.saturating_add(1);
            state.last_start = Some(Instant::now());
            return Ok(LimitPermit {
                codex_rpm: None,
                limiter: Arc::clone(self),
                scope,
            });
        }
        let reason = if !concurrency_ready { "max_concurrency" } else { "min_start_interval" };
        Err(LimitRejection {
            reason,
            in_flight: state.in_flight,
            max_concurrency,
            min_start_interval_ms,
            wait: interval_wait.or_else(|| Some(Duration::from_millis(10))),
            elapsed_since_last_start_ms: elapsed_since_last_start
                .map(|elapsed| elapsed.as_millis().min(u128::from(u64::MAX)) as u64),
        })
    }
}
impl CodexAccountCooldowns {
    /// Return the remaining request-path cooldown for one Codex account.
    ///
    /// This state is intentionally local and ephemeral:
    /// - it is only used to keep request routing from hammering an account that
    ///   just failed in the request path;
    /// - it does not participate in background refresh or token refresh;
    /// - it lazily expires on read so we do not need a separate cleanup task.
    pub(super) fn cooldown_for_account(&self, account_name: &str) -> Option<ActiveCooldown> {
        let Ok(mut blocked_until) = self.blocked_until.lock() else {
            return None;
        };
        let blocked_until_at = blocked_until.get(account_name).copied()?;
        let remaining = blocked_until_at.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            blocked_until.remove(account_name);
            return None;
        }
        Some(ActiveCooldown {
            remaining,
        })
    }

    /// Mark one Codex account as temporarily unavailable for request routing.
    ///
    /// The write semantics are deliberately "single-flight-like": once one
    /// request has already established a cooldown window, concurrent failures
    /// do not shorten it by overwriting with a smaller randomly sampled
    /// TTL. A new write only takes effect when it extends the blocked-until
    /// instant.
    pub(super) fn mark_account_cooldown(&self, account_name: &str, cooldown: Duration) {
        if cooldown.is_zero() {
            return;
        }
        let Ok(mut blocked_until) = self.blocked_until.lock() else {
            return;
        };
        let Some(next_until) = codex_cooldown_deadline(cooldown) else {
            return;
        };
        match blocked_until.get_mut(account_name) {
            Some(existing_until) if *existing_until >= next_until => {},
            Some(existing_until) => *existing_until = next_until,
            None => {
                blocked_until.insert(account_name.to_string(), next_until);
            },
        }
    }

    /// Return the remaining quota cooldown for one account/limit pair.
    pub(super) fn cooldown_for_limit(
        &self,
        account_name: &str,
        limit_id: &str,
    ) -> Option<ActiveCooldown> {
        let key = (account_name.to_string(), normalize_codex_limit_id(limit_id)?);
        let Ok(mut blocked_until) = self.limit_blocked_until.lock() else {
            return None;
        };
        let blocked_until_at = blocked_until.get(&key).copied()?;
        let remaining = blocked_until_at.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            blocked_until.remove(&key);
            return None;
        }
        Some(ActiveCooldown {
            remaining,
        })
    }

    /// Mark one account/limit pair as temporarily unavailable for quota
    /// routing without blocking unrelated limits on the account.
    pub(super) fn mark_limit_cooldown(
        &self,
        account_name: &str,
        limit_id: &str,
        cooldown: Duration,
    ) {
        if cooldown.is_zero() {
            return;
        }
        let Some(limit_id) = normalize_codex_limit_id(limit_id) else {
            return;
        };
        let Ok(mut blocked_until) = self.limit_blocked_until.lock() else {
            return;
        };
        let key = (account_name.to_string(), limit_id);
        let Some(next_until) = codex_cooldown_deadline(cooldown) else {
            return;
        };
        match blocked_until.get_mut(&key) {
            Some(existing_until) if *existing_until >= next_until => {},
            Some(existing_until) => *existing_until = next_until,
            None => {
                blocked_until.insert(key, next_until);
            },
        }
    }

    /// Return the remaining overload cooldown for one account/model route.
    pub(super) fn cooldown_for_model_overload(
        &self,
        account_name: &str,
        upstream_model: &str,
    ) -> Option<ActiveCooldown> {
        let key = model_limit_key(account_name, upstream_model)?;
        let Ok(mut blocked_until) = self.overload_blocked_until.lock() else {
            return None;
        };
        let blocked_until_at = blocked_until.get(&key).copied()?;
        let remaining = blocked_until_at.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            blocked_until.remove(&key);
            return None;
        }
        Some(ActiveCooldown {
            remaining,
        })
    }

    /// Mark one account/model route as temporarily overloaded without
    /// suppressing other models served by the same account.
    pub(super) fn mark_model_overload_cooldown(
        &self,
        account_name: &str,
        upstream_model: &str,
        cooldown: Duration,
    ) {
        if cooldown.is_zero() {
            return;
        }
        let Some(key) = model_limit_key(account_name, upstream_model) else {
            return;
        };
        let Ok(mut blocked_until) = self.overload_blocked_until.lock() else {
            return;
        };
        let Some(next_until) = codex_cooldown_deadline(cooldown) else {
            return;
        };
        match blocked_until.get_mut(&key) {
            Some(existing_until) if *existing_until >= next_until => {},
            Some(existing_until) => *existing_until = next_until,
            None => {
                blocked_until.insert(key, next_until);
            },
        }
    }
}

fn codex_cooldown_deadline(cooldown: Duration) -> Option<Instant> {
    Instant::now().checked_add(cooldown.min(CODEX_MAX_REQUEST_PATH_COOLDOWN))
}

pub(super) fn normalize_codex_limit_id(limit_id: &str) -> Option<String> {
    let normalized = limit_id.trim().to_ascii_lowercase().replace('-', "_");
    (!normalized.is_empty()).then_some(normalized)
}

impl CodexAccountCooldowns {
    pub(super) fn resolve_limit(&self, account_name: &str, upstream_model: &str) -> Option<String> {
        let key = model_limit_key(account_name, upstream_model)?;
        self.limits_by_account_model.lock().ok()?.get(&key).cloned()
    }

    pub(super) fn learn_limit(&self, account_name: &str, upstream_model: &str, limit_id: &str) {
        let Some(key) = model_limit_key(account_name, upstream_model) else {
            return;
        };
        let Some(limit_id) = normalize_codex_limit_id(limit_id) else {
            return;
        };
        if let Ok(mut limits) = self.limits_by_account_model.lock() {
            limits.insert(key, limit_id);
        }
    }
}

fn model_limit_key(account_name: &str, upstream_model: &str) -> Option<(String, String)> {
    let account_name = account_name.trim();
    let upstream_model = upstream_model.trim().to_ascii_lowercase();
    if account_name.is_empty() || upstream_model.is_empty() {
        return None;
    }
    Some((account_name.to_string(), upstream_model))
}
impl AnthropicChannelCooldowns {
    /// Return the remaining request-path cooldown for one direct Anthropic
    /// channel. Same lazy-expiring local semantics as
    /// [`CodexAccountCooldowns::cooldown_for_account`].
    pub(super) fn cooldown_for_channel(&self, channel_name: &str) -> Option<ActiveCooldown> {
        let Ok(mut blocked_until) = self.blocked_until.lock() else {
            return None;
        };
        let blocked_until_at = blocked_until.get(channel_name).copied()?;
        let remaining = blocked_until_at.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            blocked_until.remove(channel_name);
            return None;
        }
        Some(ActiveCooldown {
            remaining,
        })
    }

    /// Mark one direct Anthropic channel as temporarily unavailable. A new
    /// write only takes effect when it extends the blocked-until instant.
    pub(super) fn mark_channel_cooldown(&self, channel_name: &str, cooldown: Duration) {
        if cooldown.is_zero() {
            return;
        }
        let Ok(mut blocked_until) = self.blocked_until.lock() else {
            return;
        };
        let next_until = Instant::now() + cooldown;
        match blocked_until.get_mut(channel_name) {
            Some(existing_until) if *existing_until >= next_until => {},
            Some(existing_until) => *existing_until = next_until,
            None => {
                blocked_until.insert(channel_name.to_string(), next_until);
            },
        }
    }
}
pub fn try_acquire_key_permit(
    limiter: &Arc<RequestLimiter>,
    key: &AuthenticatedKey,
    max_concurrency: Option<u64>,
    min_start_interval_ms: Option<u64>,
) -> Result<LimitPermit, LimitRejection> {
    limiter.try_acquire(format!("key:{}", key.key_id), max_concurrency, min_start_interval_ms)
}
pub async fn wait_for_limit(rejection: Option<&LimitRejection>) {
    tokio::time::sleep(
        rejection
            .and_then(|rejection| rejection.wait)
            .unwrap_or_else(|| Duration::from_millis(10)),
    )
    .await;
}
pub fn codex_key_limit_message(rejection: &LimitRejection) -> String {
    format!(
        "key request limit reached: {} in_flight={} request_max_concurrency={} \
         request_min_start_interval_ms={} wait_ms={} elapsed_since_last_start_ms={}",
        rejection.reason,
        rejection.in_flight,
        rejection
            .max_concurrency
            .map(|value| value.to_string())
            .unwrap_or_else(|| "unlimited".to_string()),
        rejection
            .min_start_interval_ms
            .map(|value| value.to_string())
            .unwrap_or_else(|| "unlimited".to_string()),
        rejection
            .wait
            .map(|value| value.as_millis() as u64)
            .unwrap_or(0),
        rejection.elapsed_since_last_start_ms.unwrap_or(0),
    )
}
pub fn codex_key_limit_response(endpoint: &str, message: &str) -> Response {
    codex_surface_error_response_with_code(
        endpoint,
        StatusCode::TOO_MANY_REQUESTS,
        message,
        Some("codex_key_concurrency_limit"),
    )
}
pub fn kiro_key_limit_response(rejection: &LimitRejection) -> Response {
    kiro_json_error(
        StatusCode::TOO_MANY_REQUESTS,
        "rate_limit_error",
        &format!(
            "Kiro key request limit reached: {} in_flight={} request_max_concurrency={} \
             request_min_start_interval_ms={} wait_ms={}",
            rejection.reason,
            rejection.in_flight,
            rejection
                .max_concurrency
                .map(|value| value.to_string())
                .unwrap_or_else(|| "unlimited".to_string()),
            rejection
                .min_start_interval_ms
                .map(|value| value.to_string())
                .unwrap_or_else(|| "unlimited".to_string()),
            rejection
                .wait
                .map(|value| value.as_millis() as u64)
                .unwrap_or(0),
        ),
    )
}
