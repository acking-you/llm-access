//! Process-local RPM and in-flight prompt limits.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use llm_access_core::rpm_limiter::{RpmLimitRejection, RpmLimiter};

use crate::error::CursorGatewayError;

/// Combined RPM + prompt-concurrency limiter.
#[derive(Debug, Default)]
pub struct CursorLimiter {
    rpm: RpmLimiter,
    prompts: Mutex<HashMap<String, PromptScope>>,
}

#[derive(Debug, Default)]
struct PromptScope {
    in_flight: u64,
}

/// Permit for one in-flight Cursor `/v1/messages` turn.
#[derive(Debug)]
pub struct PromptPermit {
    limiter: Arc<CursorLimiter>,
    scope: String,
}

impl Drop for PromptPermit {
    fn drop(&mut self) {
        let Ok(mut scopes) = self.limiter.prompts.lock() else {
            return;
        };
        if let Some(scope) = scopes.get_mut(&self.scope) {
            scope.in_flight = scope.in_flight.saturating_sub(1);
            if scope.in_flight == 0 {
                scopes.remove(&self.scope);
            }
        }
    }
}

impl CursorLimiter {
    /// Reserve RPM then an in-flight prompt slot.
    pub fn acquire(
        self: &Arc<Self>,
        rpm_scope: &str,
        rpm_limit: u64,
        prompt_scope: &str,
        prompt_max: u64,
    ) -> Result<PromptPermit, CursorGatewayError> {
        let reservation = self
            .rpm
            .try_reserve(rpm_scope, rpm_limit, Instant::now())
            .map_err(rpm_error)?;
        let permit = self.try_acquire_prompt(prompt_scope, prompt_max)?;
        reservation.commit();
        Ok(permit)
    }

    fn try_acquire_prompt(
        self: &Arc<Self>,
        scope: &str,
        max: u64,
    ) -> Result<PromptPermit, CursorGatewayError> {
        let mut scopes = self
            .prompts
            .lock()
            .expect("cursor prompt limiter mutex poisoned");
        let state = scopes.entry(scope.to_string()).or_default();
        if max > 0 && state.in_flight >= max {
            return Err(CursorGatewayError::rate_limited(
                format!(
                    "Cursor prompt concurrency limit reached: in_flight={} max={max}",
                    state.in_flight
                ),
                1,
            ));
        }
        state.in_flight = state.in_flight.saturating_add(1);
        Ok(PromptPermit {
            limiter: Arc::clone(self),
            scope: scope.to_string(),
        })
    }

    /// Snapshot of current in-flight prompts for `scope`.
    pub fn prompt_in_flight(&self, scope: &str) -> u64 {
        self.prompts
            .lock()
            .ok()
            .and_then(|scopes| scopes.get(scope).map(|scope| scope.in_flight))
            .unwrap_or(0)
    }
}

fn rpm_error(rejection: RpmLimitRejection) -> CursorGatewayError {
    let retry_after = duration_secs_ceil(rejection.retry_after);
    CursorGatewayError::rate_limited(
        format!(
            "Cursor RPM limit reached: observed={} limit={}",
            rejection.observed, rejection.limit
        ),
        retry_after,
    )
}

fn duration_secs_ceil(duration: Duration) -> u64 {
    let secs = duration.as_secs();
    if duration.subsec_nanos() > 0 {
        secs.saturating_add(1)
    } else {
        secs.max(1)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::CursorLimiter;

    #[test]
    fn prompt_concurrency_rejects_second_slot() {
        let limiter = Arc::new(CursorLimiter::default());
        let first = limiter
            .acquire("rpm", 100, "prompt", 1)
            .expect("first prompt");
        let second = limiter.acquire("rpm", 100, "prompt", 1);
        assert!(second.is_err());
        drop(first);
        limiter
            .acquire("rpm", 100, "prompt", 1)
            .expect("after drop");
    }
}
