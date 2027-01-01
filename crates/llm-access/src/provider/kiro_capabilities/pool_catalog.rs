//! A completed inventory establishes *candidacy* until a newer inventory
//! replaces it. Only a fresh, scope-bound snapshot can also answer capability
//! questions. Otherwise only the chosen account may need a wire lookup.
mod runtime;
use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

pub(in crate::provider) use llm_access_core::store::KiroCatalogSource as Origin;
use llm_access_core::store::{
    kiro_review::{Membership, Model, Policy},
    KiroCatalogLookup, KiroCatalogObservation, ProviderKiroRoute, ProviderRouteStore,
};
pub(in crate::provider) use runtime::pack;

use super::{
    catalog_entry, catalog_key, claude_access::identity_digest, consent_granted, CatalogState,
    ListAvailableModelsResponse, MODEL_COOLDOWN,
};

#[derive(Clone, Copy, Debug, serde::Serialize)]
pub(in crate::provider) struct Evidence {
    pub source: Origin,
    pub legacy: bool,
    pub age_seconds: u64,
    pub refresh_due: bool,
    pub runtime_ready: bool,
}

/// Bounded per-selection evidence. The origin is how the in-memory inventory
/// was populated. A later on-path confirmation is accounted separately.
#[derive(Debug, Clone, serde::Serialize)]
pub(in crate::provider) struct Trace {
    #[serde(flatten)]
    prior: Option<Evidence>,
    memory_hit: bool,
    refreshed: bool,
    #[serde(skip)]
    started: Instant,
}

impl Trace {
    pub(in crate::provider) fn start(route: &ProviderKiroRoute, model: &str) -> Self {
        let entry = catalog_entry(route);
        let state = entry.state.lock().expect("catalog state");
        let started = Instant::now();
        Self {
            prior: state.evidence(started),
            memory_hit: state.availability(model, started).is_some(),
            refreshed: false,
            started,
        }
    }

    pub(in crate::provider) fn finish(&mut self, route: &ProviderKiroRoute) {
        let entry = catalog_entry(route);
        let state = entry.state.lock().expect("catalog state");
        self.refreshed = state.pool_inventory.as_ref().is_some_and(|inventory| {
            inventory.source == Origin::Live && inventory.sampled >= self.started
        });
    }
}

pub(super) struct Inventory {
    sampled: Instant,
    age_on_load: Duration,
    source: Origin,
    legacy: bool,
    has_claude: bool,
    models: Vec<(String, bool)>,
}

impl Inventory {
    pub(super) fn advertised(&self, id: &str) -> bool {
        self.models.iter().any(|(model, _)| model == id)
    }

    // The same native release may occur on different directory pages
    // under two spellings. Neither spelling can grant the other's consent.
    pub(super) fn restricted(&self, id: &str) -> bool {
        self.models.iter().any(|(model, granted)| {
            !granted && crate::provider::kiro_policy::alternates::same(id, model)
        })
    }

    pub(super) fn live(
        now: Instant,
        has_claude: bool,
        catalog: &ListAvailableModelsResponse,
    ) -> Self {
        Self {
            sampled: now,
            age_on_load: Duration::ZERO,
            source: Origin::Live,
            legacy: false,
            has_claude,
            models: catalog
                .models
                .iter()
                .map(|m| (m.model_id.clone(), consent_granted(m)))
                .collect(),
        }
    }

    fn restore(snapshot: KiroCatalogObservation, source: Origin, now_ms: i64) -> Self {
        let restricted = snapshot.restricted.into_iter().collect::<HashSet<_>>();
        Self {
            sampled: Instant::now(),
            age_on_load: Duration::from_millis(now_ms.saturating_sub(snapshot.at_ms).max(0) as u64),
            source,
            legacy: snapshot.scope_digest.is_none(),
            has_claude: !snapshot.claude.is_empty(),
            models: snapshot
                .listed
                .into_iter()
                .map(|id| {
                    let allowed = !restricted.contains(&id);
                    (id, allowed)
                })
                .collect(),
        }
    }
}

impl CatalogState {
    fn evidence(&self, now: Instant) -> Option<Evidence> {
        let inventory = self.pool_inventory.as_ref()?;
        let age = inventory
            .age_on_load
            .saturating_add(now.saturating_duration_since(inventory.sampled));
        let refresh_due = age >= self.directory_ttl(MODEL_COOLDOWN);
        Some(Evidence {
            source: inventory.source,
            legacy: inventory.legacy,
            age_seconds: age.as_secs(),
            refresh_due,
            runtime_ready: !refresh_due
                && self
                    .snapshot
                    .as_ref()
                    .is_some_and(|(_, c)| !c.models.is_empty()),
        })
    }

    pub(super) fn review_membership(
        &self,
        now: Instant,
        policy: &Policy,
    ) -> Option<(Membership, Evidence)> {
        let inventory = self.pool_inventory.as_ref()?;
        let models: Vec<_> = inventory
            .models
            .iter()
            .map(|(id, granted)| Model {
                id,
                usable: *granted
                    && !self
                        .rejected
                        .get(id)
                        .is_some_and(|at| now.saturating_duration_since(*at) < MODEL_COOLDOWN),
            })
            .collect();
        Some((policy.classify(inventory.has_claude, &models), self.evidence(now)?))
    }

    fn needs_restore(&self, now: Instant) -> bool {
        self.pool_inventory.is_none()
            && self
                .pool_lookup_at
                .is_none_or(|at| now.saturating_duration_since(at) >= MODEL_COOLDOWN)
    }
}

pub(in crate::provider) fn needs_confirmation(route: &ProviderKiroRoute, model: &str) -> bool {
    let entry = catalog_entry(route);
    let state = entry.state.lock().expect("catalog state");
    state.pool_inventory.is_none()
        || state
            .snapshot
            .as_ref()
            .is_none_or(|(_, c)| c.models.is_empty())
        || state.availability(model, Instant::now()).is_none()
}

/// One small selection histogram per leg. An inventory origin is not a new
/// network call. Never append an entire candidate list to a Usage event.
#[derive(Default, serde::Serialize)]
pub(in crate::provider) struct Selection {
    candidates: usize,
    live: usize,
    from_valkey: usize,
    from_postgres: usize,
    unknown: usize,
    runtime_ready: usize,
    refresh_due: usize,
    listed: usize,
    predicted: usize,
    not_listed: usize,
    restricted: usize,
    cooldown: usize,
}

impl Selection {
    /// Some(true) includes prior sightings which still need confirmation.
    /// Some(false) rules a candidate out without a physical call.
    pub(in crate::provider) fn classify(
        &mut self,
        route: &ProviderKiroRoute,
        model: &str,
    ) -> Option<bool> {
        let entry = catalog_entry(route);
        let state = entry.state.lock().expect("catalog state");
        let now = Instant::now();
        self.candidates += 1;
        if let Some(e) = state.evidence(now) {
            match e.source {
                Origin::Live => self.live += 1,
                Origin::Valkey => self.from_valkey += 1,
                Origin::Postgres => self.from_postgres += 1,
            }
            self.refresh_due += usize::from(e.refresh_due);
            self.runtime_ready += usize::from(e.runtime_ready);
        } else {
            self.unknown += 1;
        }
        let grant = || {
            state.pool_inventory.as_ref().and_then(|inventory| {
                inventory
                    .models
                    .iter()
                    .filter(|(id, _)| id == model)
                    .map(|(_, granted)| *granted)
                    .reduce(|a, b| a && b)
            })
        };
        match state.availability(model, now) {
            Some(false) => {
                if state
                    .rejected
                    .get(model)
                    .is_some_and(|at| now.saturating_duration_since(*at) < MODEL_COOLDOWN)
                {
                    self.cooldown += 1;
                } else if state.pool_inventory.as_ref().is_some_and(|i| i.restricted(model)) {
                    self.restricted += 1;
                } else {
                    self.not_listed += 1;
                }
                Some(false)
            },
            Some(true) => {
                self.listed += 1;
                Some(true)
            },
            None if grant() == Some(true) => {
                self.predicted += 1;
                Some(true)
            },
            None => None,
        }
    }
}

pub(super) struct Lookup<'a> {
    pub name: &'a str,
    pub identity: &'a str,
    pub key: String,
}

impl Lookup<'_> {
    fn cold(&self) -> bool {
        super::entry_by_key(self.key.clone())
            .state
            .lock()
            .expect("catalog state")
            .needs_restore(Instant::now())
    }
}

pub(in crate::provider) async fn restore(
    routes: &[ProviderKiroRoute],
    store: &dyn ProviderRouteStore,
) {
    let missing = routes
        .iter()
        .filter_map(|route| {
            let key = catalog_key(route);
            let warm = super::MODEL_CATALOG_CACHE
                .lock()
                .expect("catalog cache")
                .get(&key)
                .cloned()
                .is_some_and(|entry| {
                    !entry
                        .state
                        .lock()
                        .expect("catalog state")
                        .needs_restore(Instant::now())
                });
            (!warm).then_some(Lookup {
                name: &route.account_name,
                identity: &route.routing_identity,
                key,
            })
        })
        .collect::<Vec<_>>();
    restore_missing(missing, store, RestorePass::Demand).await;
}

#[derive(Clone, Copy)]
enum RestorePass {
    Demand,
    Warmup,
}

pub(super) async fn warm_inventory(
    lookups: Vec<Lookup<'_>>,
    store: &dyn ProviderRouteStore,
) -> usize {
    restore_missing(lookups, store, RestorePass::Warmup).await
}

// Only read eligible route names, never credentials. Coalesce concurrent cold
// starts; a slow database must not delay an already usable inventory.
async fn restore_missing(
    mut lookups: Vec<Lookup<'_>>,
    store: &dyn ProviderRouteStore,
    pass: RestorePass,
) -> usize {
    static RESTORING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    if lookups.is_empty() {
        return 0;
    }
    let mut restored = 0;
    let lookup = async {
        let _guard = RESTORING.lock().await;
        lookups.retain(Lookup::cold);
        for batch in lookups.chunks(200) {
            let queries = batch
                .iter()
                .map(|r| KiroCatalogLookup {
                    name: r.name.to_owned(),
                    identity_digest: identity_digest(r.identity),
                    scope_digest: identity_digest(&r.key),
                })
                .collect::<Vec<_>>();
            let mut history = match pass {
                RestorePass::Demand => store.kiro_pool_catalogs(&queries).await?,
                RestorePass::Warmup => store.warm_kiro_pool_catalogs(&queries).await?,
            };
            // Decoding entire inventories never occupies the async executor
            // or a catalog lock. No mutation occurs in a cancelled task.
            let prepared = tokio::task::spawn_blocking(move || {
                let now_ms = crate::provider::util::now_millis();
                queries
                    .into_iter()
                    .map(|query| {
                        let key = (query.name.clone(), query.identity_digest.clone());
                        history
                            .remove(&key)
                            .filter(|(snapshot, _)| query.accepts(snapshot))
                            .map(|(snapshot, source)| {
                                runtime::Prepared::new(snapshot, source, now_ms)
                            })
                    })
                    .collect::<Vec<_>>()
            })
            .await?;
            for (row, inventory) in batch.iter().zip(prepared) {
                let entry = super::entry_by_key(row.key.clone());
                let mut state = entry.state.lock().expect("catalog state");
                // Real traffic or the nightly scanner may have completed while
                // the query was in flight. Never replace a live observation.
                if state.pool_inventory.is_none() {
                    restored += usize::from(inventory.is_some());
                    state.pool_lookup_at = Some(Instant::now());
                    if let Some(snapshot) = inventory {
                        snapshot.apply(&mut state);
                    }
                }
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    // The budget also covers lock contention. A request must never queue
    // behind the entire startup or nightly inventory.
    let budget = match pass {
        RestorePass::Demand => Duration::from_secs(1),
        RestorePass::Warmup => Duration::from_secs(6),
    };
    if !matches!(tokio::time::timeout(budget, lookup).await, Ok(Ok(()))) {
        tracing::warn!("Kiro pool inventory restore incomplete");
    }
    restored
}
