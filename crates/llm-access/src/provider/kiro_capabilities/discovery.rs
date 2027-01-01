//! Discover public Claude aliases against this key's own eligible routes.
//! A local directory scan consumes no lease or RPM. The scheduler and normal
//! pre-send catalog verification still own every real call.
use std::{collections::BTreeMap, sync::Arc, time::Instant};

use llm_access_core::store::{ProviderKiroRoute, ProviderRouteStore};
use llm_access_kiro::scheduler::KiroRequestScheduler;
use serde::Serialize;
use serde_json::{json, Value};

use super::{
    catalog_entry, consent_granted, discovery_lease, pool_catalog, resolve_kiro_model_catalog,
    CatalogState, MODEL_COOLDOWN,
};
use crate::{
    kiro_models::KiroModelRegistry,
    provider::{
        kiro_policy::alternates::opus_version,
        route_selection::{credit_available, hydrate_kiro_route_for_dispatch},
        RpmLimiter,
    },
};

enum Check<'a> {
    Listed(&'a str),
    Missing,
    Restricted,
    Cooldown,
    Pending,
}

fn classify<'a>(
    state: &CatalogState,
    base: &'a str,
    alias: Option<&'a str>,
    now: Instant,
) -> Check<'a> {
    let forms = std::iter::once(base).chain(alias);
    if let Some(id) = forms
        .clone()
        .find(|id| state.availability(id, now) == Some(true))
    {
        return Check::Listed(id);
    }
    if forms.clone().any(|id| {
        state
            .rejected
            .get(id)
            .is_some_and(|at| now.saturating_duration_since(*at) < MODEL_COOLDOWN)
            && state
                .pool_inventory
                .as_ref()
                .is_none_or(|prior| prior.advertised(id))
    }) {
        return Check::Cooldown;
    }
    if forms
        .clone()
        .any(|id| state.availability(id, now).is_none())
    {
        return Check::Pending;
    }
    if let Some((_, catalog)) = &state.snapshot {
        if catalog.models.iter().any(|item| {
            (item.model_id == base || Some(item.model_id.as_str()) == alias)
                && !consent_granted(item)
        }) {
            return Check::Restricted;
        }
    }
    Check::Missing
}

#[derive(Default, Serialize)]
pub(in crate::provider) struct Report {
    pub native_model: Option<String>,
    candidates: usize,
    not_listed: usize,
    restricted: usize,
    cooldown: usize,
    no_credit: usize,
    listed: usize,
    unconfirmed: usize,
    busy: usize,
    checks: Vec<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub substitute: Option<Substitute>,
}

#[derive(Serialize)]
pub(in crate::provider) struct Substitute {
    pub model: String,
    accounts: usize,
    reason: &'static str,
}

impl Report {
    pub(in crate::provider) fn diagnostics(&self, model: &str) -> Value {
        let mut report = json!(self);
        report["model"] = json!(model);
        report
    }

    // Unknown routes cannot establish absence or veto other accounts with
    // positive evidence. Keep actual rejections and consent gates distinct.
    fn substitution_reason(&self) -> Option<&'static str> {
        if self.not_listed == 0
            || self.listed + self.restricted + self.cooldown > 0
            || self.not_listed + self.no_credit + self.unconfirmed + self.busy != self.candidates
        {
            return None;
        }
        Some(if self.unconfirmed + self.busy == 0 { "not_listed" } else { "no_verified_match" })
    }

    fn record(&mut self, outcome: Check<'_>) -> &'static str {
        match outcome {
            Check::Listed(id) => {
                self.listed += 1;
                self.native_model.get_or_insert_with(|| id.to_owned());
                "listed"
            },
            Check::Missing => {
                self.not_listed += 1;
                "not_listed"
            },
            Check::Cooldown => {
                self.cooldown += 1;
                "model_cooldown"
            },
            Check::Restricted => {
                self.restricted += 1;
                "restricted"
            },
            Check::Pending => {
                self.unconfirmed += 1;
                "not_checked"
            },
        }
    }
}

pub(in crate::provider) struct Search<'a> {
    pub routes: &'a [ProviderKiroRoute],
    pub store: &'a dyn ProviderRouteStore,
    pub scheduler: &'a Arc<KiroRequestScheduler>,
    pub rpm: &'a RpmLimiter,
    pub limit: usize,
    pub registry: &'a KiroModelRegistry,
}

impl Search<'_> {
    pub(in crate::provider) async fn run(
        &self,
        base: &str,
        alias: Option<&str>,
        prefer_opus: bool,
    ) -> Report {
        pool_catalog::restore(self.routes, self.store).await;
        let mut report = Report {
            candidates: self.routes.len(),
            ..Report::default()
        };
        let mut pending = Vec::new();
        // Do not spend the discovery budget on cold accounts until every
        // local exact match has had a chance to win.
        for candidate in self.routes {
            if !credit_available(candidate, self.scheduler) {
                report.no_credit += 1;
                continue;
            }
            let entry = catalog_entry(candidate);
            let state = entry.state.lock().expect("catalog state");
            let check = classify(&state, base, alias, Instant::now());
            if matches!(check, Check::Pending) {
                let prior = state.pool_inventory.as_ref().is_some_and(|i| {
                    i.advertised(base) || alias.is_some_and(|id| i.advertised(id))
                });
                pending.push((!prior, candidate));
            } else {
                report.record(check);
            }
        }
        if report.native_model.is_some() {
            report.unconfirmed = pending.len();
            return report;
        }
        pending.sort_by_key(|(unknown, _)| *unknown);
        for (_, candidate) in pending {
            if report.native_model.is_some() || report.checks.len() >= self.limit {
                report.unconfirmed += 1;
                continue;
            }
            let Some(_lease) = discovery_lease(self.scheduler, candidate) else {
                report.busy += 1;
                continue;
            };
            let result =
                match hydrate_kiro_route_for_dispatch(candidate.clone(), self.store).await {
                    Err(_) => {
                        report.unconfirmed += 1;
                        "route_hydration_failed"
                    },
                    Ok(route) if !credit_available(&route, self.scheduler) => {
                        report.no_credit += 1;
                        "no_credit"
                    },
                    Ok(route) => {
                        match resolve_kiro_model_catalog(&route, self.store, Some(base), self.rpm)
                            .await
                        {
                            Ok(Some(catalog)) => {
                                // In non-daily mode discovery caches a miss as
                                // a short negative. A response that never
                                // listed this model is a directory miss, not a
                                // runtime rejection.
                                if !catalog.models.iter().any(|m| {
                                    m.model_id == base || Some(m.model_id.as_str()) == alias
                                }) {
                                    report.record(Check::Missing)
                                } else {
                                    let entry = catalog_entry(&route);
                                    let state = entry.state.lock().expect("catalog state");
                                    report.record(classify(&state, base, alias, Instant::now()))
                                }
                            },
                            Ok(None) => report.record(Check::Pending),
                            Err(_) => {
                                report.unconfirmed += 1;
                                "discovery_failed"
                            },
                        }
                    },
                };
            report
                .checks
                .push(json!({"account":candidate.account_name,"capability":result}));
        }
        if prefer_opus {
            report.substitute = report
                .substitution_reason()
                .and_then(|reason| self.latest_opus(base, alias, reason));
        }
        report
    }

    fn latest_opus(
        &self,
        base: &str,
        alias: Option<&str>,
        reason: &'static str,
    ) -> Option<Substitute> {
        let policy = self.routes.first()?;
        let map = policy.model_name_map_json.trim();
        let mapping: BTreeMap<String, String> =
            if map.is_empty() { BTreeMap::new() } else { serde_json::from_str(map).ok()? };
        let mut counts = BTreeMap::<String, usize>::new();
        for route in self.routes {
            if !credit_available(route, self.scheduler)
                || self
                    .scheduler
                    .cooldown_for_account(&route.routing_identity)
                    .is_some()
            {
                continue;
            }
            let entry = catalog_entry(route);
            let state = entry.state.lock().expect("catalog state");
            let Some((_, catalog)) = state.snapshot.as_ref() else { continue };
            let now = Instant::now();
            // Prove both conditions using this account's fresh directory.
            // A failed probe never nominates a substitute.
            if !matches!(classify(&state, base, alias, now), Check::Missing) {
                continue;
            }
            let mut seen = std::collections::HashSet::new();
            for model in &catalog.models {
                let id = model.model_id.as_str();
                if !id.starts_with("claude-opus-")
                    || !seen.insert(id)
                    || state.availability(id, now) != Some(true)
                {
                    continue;
                }
                if let Some(n) = counts.get_mut(id) {
                    *n += 1;
                } else {
                    counts.insert(id.to_owned(), 1);
                }
            }
        }
        counts
            .into_iter()
            .filter_map(|(model, accounts)| {
                let version = opus_version(&model)?;
                if Some(version) == opus_version(base) {
                    return None;
                }
                let (major, minor) = version;
                let allowed = [
                    model.as_str(),
                    &format!("claude-opus-{major}-{minor}"),
                    &format!("claude-opus-{major}.{minor}"),
                ]
                .into_iter()
                .all(|name| {
                    mapping
                        .get(name)
                        .is_none_or(|to| opus_version(to) == Some(version))
                        && self.registry.resolve(name).is_none_or(|profile| {
                            profile.enabled
                                && !profile.overridden
                                && (!profile.authoritative_target
                                    || opus_version(&profile.target_model_id) == Some(version))
                        })
                });
                allowed.then_some((version, accounts, model))
            })
            .max()
            .map(|(_, accounts, model)| Substitute {
                model,
                accounts,
                reason,
            })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use serde_json::json;

    use super::{classify, opus_version, CatalogState, Check, Report, MODEL_COOLDOWN};

    const MODEL: &str = "claude-opus-5.6";

    #[test]
    fn directory_miss_is_neither_a_denial_nor_a_runtime_rejection() {
        let mut state = CatalogState::default();
        let now = Instant::now();
        assert!(matches!(classify(&state, MODEL, None, now), Check::Pending));
        for (items, expected) in [
            (json!([{"modelId":"claude-opus-5.5"}]), "not_listed"),
            (json!([{"modelId":MODEL},{"modelId":MODEL,"consentStatus":"REQUIRED"}]), "restricted"),
            (
                json!([{"modelId":MODEL},{"modelId":"claude-opus-5-6","consentStatus":"REQUIRED"}]),
                "restricted",
            ),
            (json!([{"modelId":"claude-opus-5-6"}]), "listed"),
            (json!([{"modelId":MODEL}]), "listed"),
        ] {
            let catalog = serde_json::from_value(json!({"models":items})).expect("directory");
            state.publish(now, &catalog);
            assert_eq!(
                Report::default().record(classify(&state, MODEL, Some("claude-opus-5-6"), now)),
                expected
            );
        }
        state.reject(MODEL, now);
        assert!(matches!(classify(&state, MODEL, None, now), Check::Cooldown));
        assert!(matches!(classify(&state, MODEL, None, now + MODEL_COOLDOWN), Check::Pending));
    }

    #[test]
    fn substitution_requires_a_confirmed_miss_and_never_hides_a_positive_or_denial() {
        let mut report = Report {
            candidates: 250,
            unconfirmed: 250,
            ..Report::default()
        };
        assert_eq!(report.substitution_reason(), None);
        report.unconfirmed = 1;
        report.busy = 1;
        report.not_listed = 248;
        assert_eq!(report.substitution_reason(), Some("no_verified_match"));
        for check in [Check::Listed(MODEL), Check::Restricted, Check::Cooldown] {
            let mut mixed = Report {
                candidates: 250,
                not_listed: 249,
                ..Report::default()
            };
            mixed.record(check);
            assert_eq!(mixed.substitution_reason(), None);
        }
        let mut all = Report {
            candidates: 250,
            ..Report::default()
        };
        for _ in 0..250 {
            all.record(Check::Missing);
        }
        assert_eq!(all.substitution_reason(), Some("not_listed"));
        let receipt = all.diagnostics(MODEL);
        assert_eq!(receipt["checks"], json!([]));
        assert!(receipt.to_string().len() < 500);
        assert!(opus_version("claude-opus-5.10") > opus_version("claude-opus-5-9"));
        assert!(opus_version("claude-opus-5.6-preview").is_none());
    }
}
