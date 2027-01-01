//! A catalog grant, a balance snapshot and dispatch eligibility are different.
//! Project totals from the same private store as the Claude account list. No
//! account identifiers, credentials or upstream errors leave this projection.
use std::collections::BTreeMap;

use llm_access_core::store::{AdminKiroAccount, KiroClaudeHistories};
use serde::Serialize;

use super::{evidence_for, identity, Condition};

const DAY_MS: i64 = 86_400_000;

#[derive(Default, Serialize)]
pub(crate) struct Overview {
    as_of_ms: i64,
    enabled_rows: usize,
    disabled_rows: usize,
    aliases: usize,
    unidentified: usize,
    claude: Group,
    limited: Group,
    absent: Group,
    unknown: Group,
    disabled: Group,
    total: Group,
}

#[derive(Default, Serialize)]
struct Group {
    identities: usize,
    funded: usize,
    limited: usize,
    missing: usize,
    stale: usize,
    manual: usize,
    incomplete: usize,
    provider_missing: usize,
    provider_remaining: f64,
    provider_limit: f64,
    remaining: f64,
    above_floor: f64,
    oldest_ms: Option<i64>,
    latest_ms: Option<i64>,
}

impl Group {
    fn record(&mut self, account: &AdminKiroAccount, limited: bool, now: i64) {
        self.identities += 1;
        self.limited += usize::from(limited);
        let Some(balance) = account.balance.as_ref().filter(|b| b.remaining.is_finite()) else {
            self.missing += 1;
            self.provider_missing += 1;
            return;
        };
        let last = account.cache.last_success_at.filter(|at| *at > 0);
        if let Some(at) = last {
            self.oldest_ms = Some(self.oldest_ms.map_or(at, |v| v.min(at)));
            self.latest_ms = Some(self.latest_ms.map_or(at, |v| v.max(at)));
        }
        self.stale += usize::from(last.is_none_or(|at| now.saturating_sub(at) >= DAY_MS));
        let remaining = balance.remaining.max(0.);
        let manual = balance.manual_usage_limit.is_some() || account.manual_usage_limit.is_some();
        let provider = if manual {
            self.manual += 1;
            self.incomplete += usize::from(
                balance.local_credit_missing_events.unwrap_or(0) > 0
                    || balance.local_credit_history_complete != Some(true),
            );
            balance
                .upstream_usage_limit
                .zip(balance.upstream_current_usage)
                .map(|(limit, used)| (limit, limit - used))
        } else {
            Some((balance.usage_limit, remaining))
        };
        if let Some((limit, left)) =
            provider.filter(|(limit, left)| limit.is_finite() && left.is_finite())
        {
            self.provider_limit += limit.max(0.);
            self.provider_remaining += left.max(0.);
        } else {
            self.provider_missing += 1;
        }
        self.remaining += remaining;
        let floor = account.minimum_remaining_credits_before_block.max(0.);
        if !account.disabled && account.cache.status == "ready" && remaining > floor {
            self.funded += 1;
            self.above_floor += remaining - floor;
        }
    }
}

pub(crate) fn credit_overview(
    accounts: &[AdminKiroAccount],
    mut history: KiroClaudeHistories,
    now: i64,
) -> Overview {
    let mut totals = Overview {
        as_of_ms: now,
        ..Overview::default()
    };
    let mut identities = BTreeMap::<_, Vec<_>>::new();
    for account in accounts {
        let unlinked = account
            .balance
            .as_ref()
            .and_then(|b| b.user_id.as_deref())
            .or(account.upstream_user_id.as_deref())
            .is_none_or(|id| id.trim().is_empty());
        let name = if unlinked { account.name.as_str() } else { identity(account) };
        identities
            .entry((unlinked, name))
            .or_default()
            .push(account);
        if account.disabled {
            totals.disabled_rows += 1;
        } else {
            totals.enabled_rows += 1;
        }
    }
    for ((unlinked, _), mut aliases) in identities {
        let disabled = aliases.iter().all(|a| a.disabled);
        aliases.retain(|a| a.disabled == disabled);
        // Newest known balance wins. Ties use the smaller remaining budget,
        // then the account name, never import order.
        let Some(&account) = aliases.iter().max_by(|a, b| {
            let left = |a: &AdminKiroAccount| {
                a.balance
                    .as_ref()
                    .map(|v| v.remaining)
                    .filter(|v| v.is_finite())
            };
            left(a)
                .is_some()
                .cmp(&left(b).is_some())
                .then_with(|| a.cache.last_success_at.cmp(&b.cache.last_success_at))
                .then_with(|| {
                    left(b)
                        .unwrap_or_default()
                        .total_cmp(&left(a).unwrap_or_default())
                })
                .then_with(|| a.name.cmp(&b.name))
        }) else {
            continue;
        };
        if disabled {
            totals.disabled.record(account, false, now);
            continue;
        }
        totals.unidentified += usize::from(unlinked);
        totals.aliases += aliases.len() - 1;
        let mut listed = false;
        let mut granted = false;
        let mut complete = true;
        for alias in aliases {
            match evidence_for(alias, &mut history).1 {
                Some(catalog) if catalog.model_count > 0 => {
                    listed |= !catalog.claude.is_empty();
                    granted |= catalog
                        .claude
                        .iter()
                        .any(|model| matches!(model.condition, Condition::Available));
                },
                _ => complete = false,
            }
        }
        // A consent requirement or a model cooldown never makes a Sol account.
        let group = if granted {
            &mut totals.claude
        } else if listed {
            &mut totals.limited
        } else if complete {
            &mut totals.absent
        } else {
            &mut totals.unknown
        };
        group.record(account, listed && !granted, now);
        totals.total.record(account, listed && !granted, now);
    }
    totals
}
