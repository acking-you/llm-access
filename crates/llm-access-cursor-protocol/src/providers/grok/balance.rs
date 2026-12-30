//! Short-lived evidence from Grok Build. The durable account snapshot is
//! authoritative for catalog eligibility, but may predate a depleted balance.
use std::{
    collections::HashMap,
    sync::{Arc, Weak},
    time::Duration,
};

use axum::{
    http::{HeaderValue, StatusCode},
    response::Response,
};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use tokio::time::Instant;

use super::{RequestContext, client::GrokError, map_error};
use crate::provider::ManagedCredential;

const EMPTY: &str = "Grok Build usage balance exhausted";
const DEFAULT_SECONDS: u64 = 180;
const MAX_SECONDS: u64 = 86_400;
const MAX_ENTRIES: usize = 4096;
type Identity = [u8; 32];

/// One cache per provider endpoint, shared across protocols and caller keys.
/// Credential replacement, team changes and different models are independent.
#[derive(Default)]
pub(super) struct BalanceWindows(Mutex<HashMap<Identity, Window>>);

struct Window {
    until: Instant,
    checking: Weak<()>,
}

/// Dropping the only strong reference abandons a cancelled or denied check.
/// Only a successful request owning this exact check can erase its window.
pub(super) struct Admission {
    key: Identity,
    check: Option<Arc<()>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Balance {
    Exhausted(u64),
    Cached(u64),
    Checking,
    Snapshot(u64),
}

impl Balance {
    pub(super) fn delay(self) -> u64 {
        match self {
            Self::Exhausted(secs) | Self::Cached(secs) | Self::Snapshot(secs) => secs,
            Self::Checking => 1,
        }
    }

    pub(super) fn record(self, ctx: &RequestContext, account: &str, model: &str) {
        if let Some(monitor) = &ctx.monitor {
            let reason = match self {
                Self::Exhausted(_) => "grok_balance_exhausted",
                Self::Cached(_) => "grok_balance_cooldown",
                Self::Checking => "grok_balance_checking",
                Self::Snapshot(_) => "model_allowance_exhausted",
            };
            monitor.account_route_decision(
                &ctx.req_id,
                serde_json::json!({
                    "reason":reason,"account_name":account,"model":model,
                    "status_code":402,"retry_after_seconds":self.delay(),
                    "sent_to_upstream":matches!(self, Self::Exhausted(_)),
                }),
            );
        }
    }

    pub(super) fn response(self) -> Response {
        let mut response = map_error(GrokError {
            status: StatusCode::PAYMENT_REQUIRED,
            should_retry: Some(false),
            retry_after: Some(self.delay().to_string()),
            message: match self {
                Self::Exhausted(_) => EMPTY,
                Self::Cached(_) => "Grok Build balance cooldown; no upstream request",
                Self::Checking => "Grok Build balance check in progress; no upstream request",
                Self::Snapshot(_) => "Grok account allowance depleted; no upstream request",
            }
            .into(),
        });
        let state = match self {
            Self::Exhausted(_) => "exhausted",
            Self::Cached(_) => "cached",
            Self::Checking => "checking",
            Self::Snapshot(_) => "snapshot",
        };
        // Only an adapter-created status crosses the internal HTTP hop.
        // Neither raw upstream messages nor account identities are forwarded.
        response
            .headers_mut()
            .insert("x-llm-access-grok-balance", HeaderValue::from_static(state));
        response
    }
}

fn identity(account: &ManagedCredential, model: &str) -> Identity {
    let mut hash = Sha256::new();
    for part in [account.account_name.as_str(), model, account.access_token.as_str()] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    hash.update([u8::from(account.selected_team_id.is_some())]);
    hash.update(account.selected_team_id.unwrap_or_default().to_be_bytes());
    hash.finalize().into()
}

fn retry_seconds(raw: Option<&str>) -> u64 {
    raw.map(str::trim)
        .and_then(|field| {
            field.parse::<u64>().ok().or_else(|| {
                let reset = time::OffsetDateTime::parse(
                    field,
                    &time::format_description::well_known::Rfc2822,
                )
                .ok()?;
                u64::try_from(
                    reset.unix_timestamp() - time::OffsetDateTime::now_utc().unix_timestamp(),
                )
                .ok()
            })
        })
        .filter(|v| *v > 0)
        .unwrap_or(DEFAULT_SECONDS)
        .min(MAX_SECONDS)
}

impl BalanceWindows {
    pub(super) fn admit(
        &self,
        account: &ManagedCredential,
        model: &str,
    ) -> Result<Admission, Balance> {
        let key = identity(account, model);
        let mut entries = self.0.lock();
        let Some(entry) = entries.get_mut(&key) else {
            return Ok(Admission {
                key,
                check: None,
            });
        };
        let remaining = entry.until.saturating_duration_since(Instant::now());
        if !remaining.is_zero() {
            return Err(Balance::Cached(
                remaining.as_secs() + u64::from(remaining.subsec_nanos() != 0),
            ));
        }
        if entry.checking.strong_count() > 0 {
            return Err(Balance::Checking);
        }
        let check = Arc::new(());
        entry.checking = Arc::downgrade(&check);
        Ok(Admission {
            key,
            check: Some(check),
        })
    }

    pub(super) fn success(&self, admission: &Admission) {
        if let Some(check) = &admission.check {
            let mut entries = self.0.lock();
            if entries
                .get(&admission.key)
                .is_some_and(|entry| entry.checking.ptr_eq(&Arc::downgrade(check)))
            {
                entries.remove(&admission.key);
            }
        }
    }

    pub(super) fn rejected(&self, admission: &Admission, error: &GrokError) -> Option<Balance> {
        if error.status != StatusCode::PAYMENT_REQUIRED
            || !error
                .message
                .trim()
                .trim_end_matches('.')
                .eq_ignore_ascii_case(EMPTY)
        {
            return None;
        }
        let delay = retry_seconds(error.retry_after.as_deref());
        let mut entries = self.0.lock();
        let now = Instant::now();
        if entries.len() >= MAX_ENTRIES && !entries.contains_key(&admission.key) {
            entries.retain(|_, w| w.until > now || w.checking.strong_count() > 0);
            if entries.len() >= MAX_ENTRIES {
                return Some(Balance::Exhausted(delay));
            }
        }
        let until = now + Duration::from_secs(delay);
        let until = entries
            .get(&admission.key)
            .map_or(until, |old| old.until.max(until));
        entries.insert(admission.key, Window {
            until,
            checking: Weak::new(),
        });
        Some(Balance::Exhausted(delay))
    }
}
