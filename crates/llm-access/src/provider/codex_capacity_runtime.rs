//! Small in-process snapshots for the account inventory; no usage queries.
//!
//! ```text
//! account page ── every 5s ──> registered names + effective alias policies
//!                                  │
//!                request scopes lock (concurrency / pacing)
//!                  ├─ registry lock ──> effective policy ──> release
//!                  ├─ RPM lock ───────> rolling starts ────> release
//!                  ├─ cooldown lock ──> remaining wait ────> release
//!                  └─ sessions lock ──> roots / children ──> release
//!                                  │
//!                             release scopes ──> JSON response
//! ```
//!
//! The inner locks are acquired separately and never acquire request scopes
//! in return. Keep network/usage-store calls outside this synchronous path.
//! Each counter is a live snapshot; the group is not one atomic observation
//! across all limiters. Instance ID and uptime identify process-local resets.

use std::time::{Duration, Instant};

use llm_access_core::store::AdminCodexAccount;
use serde_json::{json, Value};

use super::{codex_capacity::RuntimeAccount, ProviderState};

impl ProviderState {
    pub(crate) fn forget_codex_account_runtime(&self, name: &str) {
        self.codex_session_capacity.unregister(name);
    }

    pub(crate) fn register_codex_account_runtime(&self, accounts: &[AdminCodexAccount]) {
        for account in accounts {
            self.codex_session_capacity.register(RuntimeAccount {
                name: account.name.clone(),
                identity: account
                    .account_id
                    .clone()
                    .unwrap_or_else(|| account.name.clone()),
                rpm_limit: account.request_rpm_limit,
                max_concurrency: account.request_max_concurrency,
                min_start_interval_ms: account.request_min_start_interval_ms,
                policy: account.session_capacity,
            });
        }
    }

    pub(crate) fn codex_accounts_runtime(&self, names: &[String]) -> Value {
        let now = Instant::now();
        let settings = self.codex_session_capacity.registered(names);
        let scopes = self
            .request_limiter
            .scopes
            .lock()
            .expect("request limiter mutex poisoned");
        let accounts = settings.iter().map(|configured| {
            let account = self.codex_session_capacity.effective_settings(configured);
            let scope = scopes.get(&format!("account:codex:{}", account.name));
            let interval_wait = scope.and_then(|scope| scope.last_start).and_then(|last| account.min_start_interval_ms.map(|interval| Duration::from_millis(interval).saturating_sub(now.saturating_duration_since(last)).as_millis() as u64)).unwrap_or(0);
            json!({
                "name": account.name,
                "rpm": self.rpm_limiter.snapshot(&format!("codex:{}", account.identity), account.rpm_limit, now),
                "concurrency": {"in_flight": scope.map_or(0, |scope| scope.in_flight), "limit": account.max_concurrency},
                "min_start_interval_ms": account.min_start_interval_ms,
                "pacing_wait_ms": interval_wait,
                "cooldown_ms": self.codex_account_cooldowns.cooldown_for_account(&account.name).map(|cooldown| cooldown.remaining.as_millis() as u64).unwrap_or(0),
                "sessions": self.codex_session_capacity.snapshot(&account.identity, account.policy, now),
                "session_capacity": account.policy,
                "configured_session_capacity": configured.policy,
            })
        }).collect::<Vec<_>>();
        json!({"accounts": accounts, "generated_at": super::util::now_millis(), "instance_id": self.codex_session_capacity.instance_id, "uptime_ms": self.codex_session_capacity.started_at.elapsed().as_millis() as u64, "scope": "process"})
    }
}
