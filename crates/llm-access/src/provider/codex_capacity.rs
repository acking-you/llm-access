//! Account-scoped session admission. Exposure history is independent of binding
//! eviction.
//!
//! ```text
//! registry[local account name]             accounts[upstream rpm_identity]
//!   alias A ─┐                              ├─ roots[wire root ID]
//!   alias B ─┴─ intersect policies ──────────┤    owner + last upstream start
//!                                           ├─ bindings[(class, gateway key, client thread)]
//!                                           │    wire IDs + leases + response owners
//!                                           └─ new_children[upstream start times]
//!
//! reserve under accounts lock ──> binding.leases += 1
//!   ├─ abort before send ──> final lease drop removes the unsent binding
//!   └─ mark_sent ─────────> record exposure; child also refreshes its root
//!        └─ final lease drop ──> unpin; exposure remains until window expiry
//! ```
//!
//! Each synchronous method holds at most one of the two capacity mutexes;
//! neither lock crosses an await or calls back into the request/RPM limiters.
//! `reserve` chooses a packing position and binds it under the same lock.
//! Ordinary leases pin roots even after the clock window would have expired.
//! Internal reviews retain identities and leases without recording root
//! exposure.

use std::{
    collections::VecDeque,
    hash::RandomState,
    sync::Arc,
    time::{Duration, Instant},
};

use hashbrown::{HashMap, HashSet};
use llm_access_core::store::{CodexSessionCapacityConfig, ProviderCodexRoute};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

#[cfg(test)]
mod lifecycle_tests;
mod persistence;
mod rotation;

const BINDING_RETENTION: Duration = Duration::from_secs(86_400);
// Reviews send full history. Idle bookkeeping is a bounded cache, while
// active leases remain pinned until the request finishes.
const REVIEW_BINDING_RETENTION: Duration = Duration::from_secs(3_600);
const MAX_REVIEW_BINDINGS: usize = 1_024;
const MAX_REVIEW_RESPONSES_PER_BINDING: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum SessionClass {
    Ordinary,
    InternalReview,
}

impl SessionClass {
    fn retention(self) -> Duration {
        match self {
            Self::Ordinary => BINDING_RETENTION,
            Self::InternalReview => REVIEW_BINDING_RETENTION,
        }
    }
}

type BindingKey = (SessionClass, String, String);

#[derive(Debug, Clone)]
pub(super) struct SessionInput {
    pub class: SessionClass,
    pub owner: String,
    pub root: String,
    pub thread: String,
    pub parent: Option<String>,
    pub continuation: bool,
    pub previous_response_id: Option<String>,
    pub mountable: bool,
}

impl SessionInput {
    fn binding_key(&self, thread: &str) -> BindingKey {
        (self.class, self.owner.clone(), thread.to_string())
    }
}

pub(super) use llm_access_codex::request::CodexAccountSessionIdentity as SessionAssignment;
use llm_access_codex::request::CodexIdentityCache;

#[derive(Debug, Clone, Serialize)]
pub(super) struct CapacityRejection {
    pub reason: &'static str,
    pub roots_used: u64,
    pub root_limit: u64,
    pub retry_after_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub(crate) struct SessionCapacitySnapshot {
    pub roots_used: u64,
    pub roots_reserved: u64,
    pub mounted_sessions: u64,
    pub native_subagent_threads: u64,
    pub new_children_in_window: u64,
    pub subagent_slots_remaining: u64,
    pub in_flight: u64,
    pub next_root_expiry_ms: Option<u64>,
    pub accepting_roots: u64,
    pub draining_roots: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MountTarget {
    session_id: String,
    parent_thread_id: String,
}

#[derive(Debug)]
struct Binding {
    assignment: SessionAssignment,
    last_seen: Option<Instant>,
    leases: u64,
    responses: HashMap<String, Instant>,
}

#[derive(Debug)]
struct RootExposure {
    owner: String,
    thread_id: Option<String>,
    last_seen: Instant,
    created_at: Instant,
    draining_since: Option<Instant>,
}

#[derive(Debug, Default)]
struct AccountSessions {
    roots: HashMap<String, RootExposure>,
    // Client-chosen thread IDs retain HashDoS-resistant hashing. Internal
    // UUID/account indexes use hashbrown's default hasher, as the dispatch cache does.
    bindings: HashMap<BindingKey, Binding, RandomState>,
    new_children: VecDeque<Instant>,
    last_rotation_started: Option<Instant>,
}

impl AccountSessions {
    fn ordinary_bindings(&self) -> impl Iterator<Item = &Binding> {
        self.bindings.iter().filter_map(|((class, ..), binding)| {
            (*class == SessionClass::Ordinary).then_some(binding)
        })
    }

    fn review_bindings(&self) -> impl Iterator<Item = (&BindingKey, &Binding)> {
        self.bindings
            .iter()
            .filter(|((class, ..), _)| *class == SessionClass::InternalReview)
    }

    fn oldest_idle_review(&self) -> Option<BindingKey> {
        self.review_bindings()
            .filter(|(_, binding)| binding.leases == 0)
            .min_by_key(|(_, binding)| binding.last_seen)
            .map(|(key, _)| key.clone())
    }

    fn prune(&mut self, now: Instant) {
        // Retain the longest supported exposure window: increasing a live policy
        // must not forget upstream starts already observed under a shorter window.
        let retained = self.active_family_threads(BINDING_RETENTION, now);
        self.bindings.retain(|(class, owner, _), binding| {
            binding.leases > 0
                || binding
                    .last_seen
                    .is_some_and(|seen| now.saturating_duration_since(seen) < class.retention())
                || (*class == SessionClass::Ordinary
                    && retained.contains(&(owner.clone(), binding.assignment.thread_id.clone())))
        });
        let pinned: HashSet<_> = self
            .ordinary_bindings()
            .filter(|binding| binding.leases > 0)
            .map(|binding| binding.assignment.session_id.clone())
            .collect();
        self.roots.retain(|id, root| {
            pinned.contains(id) || now.saturating_duration_since(root.last_seen) < BINDING_RETENTION
        });
        while self
            .new_children
            .front()
            .is_some_and(|seen| now.saturating_duration_since(*seen) >= BINDING_RETENTION)
        {
            self.new_children.pop_front();
        }
    }

    fn active_roots(&self, policy: CodexSessionCapacityConfig, now: Instant) -> HashSet<String> {
        let window = Duration::from_secs(policy.window_seconds);
        self.roots
            .iter()
            .filter(|(_, root)| now.saturating_duration_since(root.last_seen) < window)
            .map(|(id, _)| id.clone())
            .chain(
                self.ordinary_bindings()
                    .filter(|binding| binding.leases > 0)
                    .map(|binding| binding.assignment.session_id.clone()),
            )
            .collect()
    }

    fn child_active(binding: &Binding, window: Duration, now: Instant) -> bool {
        binding.leases > 0
            || binding
                .last_seen
                .is_some_and(|seen| now.saturating_duration_since(seen) < window)
    }

    // A native descendant occupies its synthetic parent's family position.
    // Traverse client ancestry with cycle detection; no second synthetic level
    // is created, even when a client supplies a deeper native tree.
    fn active_family_threads(&self, window: Duration, now: Instant) -> HashSet<(String, String)> {
        let parents: HashMap<_, _> = self
            .bindings
            .iter()
            .filter(|((class, ..), _)| *class == SessionClass::Ordinary)
            .map(|((_, owner, _), binding)| {
                (
                    (owner.as_str(), binding.assignment.thread_id.as_str()),
                    binding.assignment.parent_thread_id.as_deref(),
                )
            })
            .collect();
        let mut active = HashSet::new();
        for ((class, owner, _), binding) in &self.bindings {
            if *class != SessionClass::Ordinary || !Self::child_active(binding, window, now) {
                continue;
            }
            let mut thread = Some(binding.assignment.thread_id.as_str());
            while let Some(id) = thread {
                if !active.insert((owner.clone(), id.to_owned())) {
                    break;
                }
                thread = parents.get(&(owner.as_str(), id)).copied().flatten();
            }
        }
        active
    }

    fn refresh_ancestors(&mut self, owner: &str, parent_thread_id: Option<&str>, now: Instant) {
        let mut parent_thread_id = parent_thread_id.map(str::to_owned);
        let mut visited = HashSet::new();
        while let Some(thread_id) = parent_thread_id {
            if !visited.insert(thread_id.clone()) {
                break;
            }
            let next_parent =
                self.bindings
                    .iter_mut()
                    .find_map(|((class, binding_owner, _), binding)| {
                        (*class == SessionClass::Ordinary
                            && binding_owner == owner
                            && binding.assignment.thread_id == thread_id)
                            .then(|| {
                                binding.last_seen = Some(now);
                                binding.assignment.parent_thread_id.clone()
                            })
                    });
            parent_thread_id = next_parent.flatten();
        }
    }

    fn snapshot(
        &self,
        policy: CodexSessionCapacityConfig,
        now: Instant,
    ) -> SessionCapacitySnapshot {
        let window = Duration::from_secs(policy.window_seconds);
        let active_roots = self.active_roots(policy, now);
        let reserved_roots: HashSet<_> = self
            .ordinary_bindings()
            .filter(|binding| {
                binding.leases > 0
                    && self
                        .roots
                        .get(&binding.assignment.session_id)
                        .is_none_or(|root| now.saturating_duration_since(root.last_seen) >= window)
            })
            .map(|binding| &binding.assignment.session_id)
            .collect();
        let active_families = self.active_family_threads(window, now);
        let mounted_sessions = self
            .bindings
            .iter()
            .filter(|((class, owner, _), binding)| {
                *class == SessionClass::Ordinary
                    && binding.assignment.synthetic_subagent
                    && active_families
                        .contains(&(owner.clone(), binding.assignment.thread_id.clone()))
            })
            .count() as u64;
        let new_children_in_window = self
            .new_children
            .iter()
            .filter(|seen| now.saturating_duration_since(**seen) < window)
            .count() as u64;
        SessionCapacitySnapshot {
            roots_used: active_roots.len() as u64,
            roots_reserved: reserved_roots.len() as u64,
            mounted_sessions,
            native_subagent_threads: self
                .ordinary_bindings()
                .filter(|binding| {
                    !binding.assignment.synthetic_subagent
                        && binding.assignment.parent_thread_id.is_some()
                        && Self::child_active(binding, window, now)
                })
                .count() as u64,
            new_children_in_window,
            subagent_slots_remaining: if policy.subagent_fallback_enabled {
                self.roots
                    .iter()
                    .filter(|(id, root)| active_roots.contains(*id) && root.thread_id.is_some())
                    .filter(|(_, root)| root.draining_since.is_none())
                    .map(|(id, root)| {
                        policy
                            .max_children_per_root
                            .saturating_sub(self.root_load(id, &root.owner, &active_families).0)
                    })
                    .sum()
            } else {
                0
            },
            in_flight: self.bindings.values().map(|binding| binding.leases).sum(),
            next_root_expiry_ms: self
                .roots
                .iter()
                .filter(|(id, root)| {
                    active_roots.contains(*id)
                        && now.saturating_duration_since(root.last_seen) < window
                })
                .map(|(_, root)| {
                    duration_ms(
                        window.saturating_sub(now.saturating_duration_since(root.last_seen)),
                    )
                })
                .min(),
            accepting_roots: self
                .roots
                .iter()
                .filter(|(id, root)| {
                    active_roots.contains(*id)
                        && root.thread_id.is_some()
                        && root.draining_since.is_none()
                })
                .count() as u64,
            draining_roots: self
                .roots
                .iter()
                .filter(|(id, root)| active_roots.contains(*id) && root.draining_since.is_some())
                .count() as u64,
        }
    }

    fn plan(
        &self,
        ids: &mut llm_access_codex::request::CodexIdentityScope,
        identity: &str,
        policy: CodexSessionCapacityConfig,
        input: &SessionInput,
        now: Instant,
    ) -> Result<(SessionAssignment, &'static str), CapacityRejection> {
        let snapshot = self.snapshot(policy, now);
        let reject = |reason| CapacityRejection {
            reason,
            roots_used: snapshot.roots_used,
            root_limit: policy.max_root_sessions,
            retry_after_ms: snapshot
                .next_root_expiry_ms
                .unwrap_or(policy.window_seconds * 1000)
                .max(1),
        };
        let existing = self.bindings.get(&input.binding_key(&input.thread));
        if input.continuation && existing.is_none_or(|binding| binding.last_seen.is_none()) {
            return Err(reject("session_continuation_unbound"));
        }
        let active_roots = self.active_roots(policy, now);
        let normal = existing
            .map(|binding| binding.assignment.clone())
            .unwrap_or_else(|| {
                for node in std::iter::once(input.root.as_str()).chain(input.parent.as_deref()) {
                    if let Some(binding) = self.bindings.get(&input.binding_key(node)) {
                        ids.seed_node(identity, &input.owner, node, &binding.assignment.thread_id)
                            .expect("admitted identity; at most three references");
                    }
                }
                let family = input
                    .parent
                    .as_ref()
                    .and_then(|parent| self.bindings.get(&input.binding_key(parent)))
                    .or_else(|| self.bindings.get(&input.binding_key(&input.root)));
                let mut assignment = SessionAssignment::allocate(
                    ids,
                    identity,
                    &input.owner,
                    &input.root,
                    &input.thread,
                    input.parent.as_deref(),
                )
                .expect("at most three identity references");
                if let Some(family) = family {
                    assignment
                        .session_id
                        .clone_from(&family.assignment.session_id);
                }
                assignment
            });
        if input.class == SessionClass::InternalReview {
            if existing.is_none()
                && self.review_bindings().count() >= MAX_REVIEW_BINDINGS
                && self.oldest_idle_review().is_none()
            {
                return Err(CapacityRejection {
                    retry_after_ms: 1_000,
                    ..reject("review_sessions_full")
                });
            }
            return Ok((normal, "internal_review"));
        }
        if policy.max_root_sessions == 0 {
            return Ok((normal, "identity_only"));
        }
        // prism-codex packs only new standalone conversations. A recorded
        // identity survives idle windows, configuration changes and pool growth.
        if existing.is_some() {
            return Ok((normal, "reuse"));
        }
        if input.parent.is_some() {
            return Ok((normal, "native_subagent"));
        }
        // Prism's soft target belongs to the account. Hosts remain isolated
        // by authenticated key; a key with no own host opens another root.
        let at_target =
            policy.max_root_sessions > 0 && snapshot.roots_used >= policy.max_root_sessions;
        if (policy.fill_subagents_first || at_target)
            && input.mountable
            && !input.continuation
            && policy.subagent_fallback_enabled
        {
            if let Some(target) = self.mount_host(policy, &input.owner, &active_roots, now) {
                return Ok((
                    SessionAssignment {
                        session_id: target.session_id,
                        thread_id: normal.thread_id,
                        parent_thread_id: Some(target.parent_thread_id),
                        synthetic_subagent: true,
                    },
                    "subagent_fallback",
                ));
            }
        }
        // Root and child counts are packing targets, not admission limits.
        // No same-key host or no free direct child slot means another root;
        // never manufacture a second synthetic level or reject this request.
        let expanding = at_target
            || (policy.fill_subagents_first
                && self.roots.values().any(|root| root.owner == input.owner));
        Ok((normal, if expanding { "expanded_root" } else { "new_root" }))
    }

    fn root_load(
        &self,
        id: &str,
        owner: &str,
        active_families: &HashSet<(String, String)>,
    ) -> (u64, u64) {
        self.ordinary_bindings()
            .filter(|binding| binding.assignment.session_id == id)
            .fold((0, 0), |(children, leases), binding| {
                let active_child = binding.assignment.synthetic_subagent
                    && active_families
                        .contains(&(owner.to_owned(), binding.assignment.thread_id.clone()));
                (children + u64::from(active_child), leases + binding.leases)
            })
    }

    fn mount_host(
        &self,
        policy: CodexSessionCapacityConfig,
        owner: &str,
        active_roots: &HashSet<String>,
        now: Instant,
    ) -> Option<MountTarget> {
        let window = Duration::from_secs(policy.window_seconds);
        let active_families = self.active_family_threads(window, now);
        self.roots
            .iter()
            .filter(|(id, root)| {
                root.owner == owner
                    && root.thread_id.is_some()
                    && root.draining_since.is_none()
                    && active_roots.contains(*id)
            })
            .filter_map(|(id, root)| {
                let (children, in_flight) = self.root_load(id, owner, &active_families);
                (children < policy.max_children_per_root).then_some((id, root, children, in_flight))
            })
            .min_by(|left, right| {
                left.2
                    .cmp(&right.2)
                    .then_with(|| left.3.cmp(&right.3))
                    .then_with(|| left.1.created_at.cmp(&right.1.created_at))
                    .then_with(|| left.0.cmp(right.0))
            })
            .map(|(id, root, _, _)| MountTarget {
                session_id: id.clone(),
                parent_thread_id: root.thread_id.clone().expect("known root thread"),
            })
    }
}

fn duration_ms(duration: Duration) -> u64 {
    duration.as_millis().min(u128::from(u64::MAX)) as u64
}

#[derive(Debug, Clone)]
pub(super) struct RuntimeAccount {
    pub name: String,
    pub identity: String,
    pub rpm_limit: u64,
    pub max_concurrency: Option<u64>,
    pub min_start_interval_ms: Option<u64>,
    pub policy: CodexSessionCapacityConfig,
}

#[derive(Debug)]
pub(super) struct CodexSessionCapacity {
    pub identities: Arc<CodexIdentityCache>,
    accounts: Mutex<HashMap<String, AccountSessions>>,
    registry: Mutex<HashMap<String, RuntimeAccount>>,
    // Hash opaque tokens to bound memory and keep credentials out of diagnostics.
    turn_state_owners: Mutex<lru::LruCache<[u8; 32], String>>,
    pub started_at: Instant,
    pub instance_id: String,
    restored: tokio::sync::OnceCell<()>,
    persistence: Mutex<persistence::PersistenceStatus>,
    snapshot_lock: tokio::sync::Mutex<()>,
}

impl Default for CodexSessionCapacity {
    fn default() -> Self {
        Self {
            identities: Arc::new(CodexIdentityCache::default()),
            accounts: Mutex::default(),
            registry: Mutex::default(),
            turn_state_owners: Mutex::new(lru::LruCache::new(
                std::num::NonZeroUsize::new(16_384).expect("positive cache capacity"),
            )),
            started_at: Instant::now(),
            instance_id: uuid::Uuid::new_v4().to_string(),
            restored: tokio::sync::OnceCell::new(),
            persistence: Mutex::default(),
            snapshot_lock: tokio::sync::Mutex::new(()),
        }
    }
}

impl CodexSessionCapacity {
    /// Seed known client nodes without extending their durable retention.
    pub fn seed_bound_identity_nodes(
        &self,
        ids: &mut llm_access_codex::request::CodexIdentityScope,
        account: &str,
        input: &SessionInput,
        forked_from: Option<&str>,
    ) -> llm_access_codex::error::CodexGatewayResult<()> {
        let accounts = self.accounts.lock();
        if let Some(account_state) = accounts.get(account) {
            for node in
                [Some(input.root.as_str()), Some(input.thread.as_str()), input.parent.as_deref()]
                    .into_iter()
                    .flatten()
                    .chain(forked_from)
            {
                if let Some(binding) = account_state.bindings.get(&input.binding_key(node)) {
                    ids.seed_node(account, &input.owner, node, &binding.assignment.thread_id)?;
                }
            }
        }
        Ok(())
    }

    /// Sticky routing belongs to the account that first accepted a token.
    /// Remember ownership across requests: Codex retains its first token for
    /// the whole turn, so checking only the immediate failover is insufficient.
    pub fn foreign_turn_state(
        &self,
        owner: &str,
        token: &str,
        identity: &str,
        previous_account: Option<&str>,
    ) -> bool {
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new();
        digest.update(owner.len().to_be_bytes());
        digest.update(owner);
        digest.update(token);
        let key: [u8; 32] = digest.finalize().into();
        let previous_identity = previous_account.and_then(|name| {
            self.registry
                .lock()
                .get(name)
                .map(|account| account.identity.clone())
        });
        let mut owners = self.turn_state_owners.lock();
        let observed_owner =
            owners.get_or_insert(key, || previous_identity.unwrap_or_else(|| identity.to_string()));
        observed_owner != identity
    }

    pub fn register(&self, settings: RuntimeAccount) {
        self.registry.lock().insert(settings.name.clone(), settings);
    }

    pub fn unregister(&self, name: &str) {
        self.registry.lock().remove(name);
        // Exposure belongs to the upstream identity and survives deleting an
        // alias.
    }

    pub fn register_routes(&self, routes: &[ProviderCodexRoute]) {
        let mut registry = self.registry.lock();
        for route in routes {
            registry.insert(route.account_name.clone(), RuntimeAccount {
                name: route.account_name.clone(),
                identity: route.rpm_identity.clone(),
                rpm_limit: route.account_request_rpm_limit,
                max_concurrency: route.account_request_max_concurrency,
                min_start_interval_ms: route.account_request_min_start_interval_ms,
                policy: route.session_capacity,
            });
        }
    }

    pub fn normalize_routes(&self, routes: &mut [ProviderCodexRoute]) {
        let registry = self.registry.lock();
        let mut limits = HashMap::<&str, (u64, CodexSessionCapacityConfig)>::new();
        for account in registry.values() {
            limits
                .entry(&account.identity)
                .and_modify(|(rpm, policy)| {
                    *rpm = (*rpm).min(account.rpm_limit);
                    *policy = policy.intersect(account.policy);
                })
                .or_insert((account.rpm_limit, account.policy));
        }
        for route in routes {
            if let Some((rpm, policy)) = limits.get(route.rpm_identity.as_str()) {
                route.account_request_rpm_limit = *rpm;
                route.session_capacity = *policy;
            }
        }
    }

    pub fn registered(&self, names: &[String]) -> Vec<RuntimeAccount> {
        let registry = self.registry.lock();
        names
            .iter()
            .filter_map(|name| registry.get(name).cloned())
            .collect()
    }

    pub fn effective_settings(&self, settings: &RuntimeAccount) -> RuntimeAccount {
        let registry = self.registry.lock();
        let mut effective = settings.clone();
        for other in registry
            .values()
            .filter(|other| other.identity == settings.identity)
        {
            effective.rpm_limit = effective.rpm_limit.min(other.rpm_limit);
            effective.policy = effective.policy.intersect(other.policy);
        }
        effective
    }

    #[cfg(test)]
    pub fn preview(
        &self,
        route: &ProviderCodexRoute,
        input: &SessionInput,
        now: Instant,
    ) -> Result<(), CapacityRejection> {
        let mut accounts = self.accounts.lock();
        let account = accounts.entry(route.rpm_identity.clone()).or_default();
        account.prune(now);
        account
            .plan(
                &mut self.identities.scope(),
                &route.rpm_identity,
                route.session_capacity,
                input,
                now,
            )
            .map(|_| ())
    }

    #[cfg(test)]
    pub fn reserve(
        self: &Arc<Self>,
        route: &ProviderCodexRoute,
        input: &SessionInput,
        now: Instant,
    ) -> Result<Option<Arc<SessionLease>>, CapacityRejection> {
        self.reserve_with_identities(route, input, now, &mut self.identities.scope())
    }

    pub fn reserve_with_identities(
        self: &Arc<Self>,
        route: &ProviderCodexRoute,
        input: &SessionInput,
        now: Instant,
        ids: &mut llm_access_codex::request::CodexIdentityScope,
    ) -> Result<Option<Arc<SessionLease>>, CapacityRejection> {
        // Select and reserve the family position under one lock. A full pool
        // expands; only continuation ownership or the review cache can reject.
        let mut accounts = self.accounts.lock();
        let account = accounts.entry(route.rpm_identity.clone()).or_default();
        account.prune(now);
        let key = input.binding_key(&input.thread);
        let rotation = if input.class == SessionClass::Ordinary
            && route.session_capacity.max_root_sessions > 0
        {
            account.rotate(route.session_capacity, now)
        } else {
            None
        };
        let (assignment, decision) =
            account.plan(ids, &route.rpm_identity, route.session_capacity, input, now)?;
        if input.class == SessionClass::InternalReview
            && !account.bindings.contains_key(&key)
            && account.review_bindings().count() >= MAX_REVIEW_BINDINGS
        {
            // plan and eviction occur under the same mutex. Never evict an
            // active review or touch ordinary bindings to make room.
            if let Some(oldest) = account.oldest_idle_review() {
                account.bindings.remove(&oldest);
            }
        }
        let binding = account
            .bindings
            .entry(key.clone())
            .or_insert_with(|| Binding {
                assignment: assignment.clone(),
                last_seen: None,
                leases: 0,
                responses: HashMap::new(),
            });
        binding.leases += 1;
        Ok(Some(Arc::new(SessionLease {
            capacity: Arc::clone(self),
            identity: route.rpm_identity.clone(),
            key,
            assignment,
            decision,
            rotation,
        })))
    }

    pub fn bound_identity(&self, input: &SessionInput) -> Option<String> {
        let accounts = self.accounts.lock();
        accounts
            .iter()
            .filter_map(|(identity, account)| {
                account
                    .bindings
                    .get(&input.binding_key(&input.thread))
                    .and_then(|binding| binding.last_seen.map(|seen| (identity, seen)))
            })
            .max_by_key(|(_, seen)| *seen)
            .map(|(identity, _)| identity.clone())
    }

    pub fn continuation_identity(&self, input: &SessionInput) -> Option<String> {
        let response_id = input.previous_response_id.as_ref()?;
        let accounts = self.accounts.lock();
        accounts.iter().find_map(|(identity, account)| {
            account
                .bindings
                .get(&input.binding_key(&input.thread))
                .filter(|binding| {
                    binding
                        .responses
                        .get(response_id)
                        .is_some_and(|seen| seen.elapsed() < input.class.retention())
                })
                .map(|_| identity.clone())
        })
    }

    pub fn snapshot(
        &self,
        identity: &str,
        policy: CodexSessionCapacityConfig,
        now: Instant,
    ) -> SessionCapacitySnapshot {
        let mut accounts = self.accounts.lock();
        let Some(account) = accounts.get_mut(identity) else {
            return SessionCapacitySnapshot::default();
        };
        account.prune(now);
        account.snapshot(policy, now)
    }
}

#[derive(Debug)]
pub(super) struct SessionLease {
    capacity: Arc<CodexSessionCapacity>,
    identity: String,
    key: BindingKey,
    pub assignment: SessionAssignment,
    pub decision: &'static str,
    pub rotation: Option<serde_json::Value>,
}

impl SessionLease {
    pub fn remember_response(&self, value: &serde_json::Value) {
        // upstream response ID ──> (gateway key, client thread, account)
        //                                  └─ continuation_identity pins reconnects
        // Record ownership before restoring echoed client metadata. Response IDs
        // themselves are upstream continuation tokens and are never rewritten.
        let response = value.get("response").unwrap_or(value);
        if value.get("response").is_none() && response.get("output").is_none() {
            return;
        }
        let Some(id) = response
            .get("id")
            .and_then(serde_json::Value::as_str)
            .filter(|id| !id.is_empty() && id.len() <= 256)
        else {
            return;
        };
        let mut accounts = self.capacity.accounts.lock();
        if let Some(binding) = accounts
            .get_mut(&self.identity)
            .and_then(|account| account.bindings.get_mut(&self.key))
        {
            binding
                .responses
                .retain(|_, seen| seen.elapsed() < self.key.0.retention());
            if self.key.0 == SessionClass::InternalReview
                && !binding.responses.contains_key(id)
                && binding.responses.len() >= MAX_REVIEW_RESPONSES_PER_BINDING
            {
                if let Some(oldest) = binding
                    .responses
                    .iter()
                    .min_by_key(|(_, seen)| **seen)
                    .map(|(id, _)| id.clone())
                {
                    binding.responses.remove(&oldest);
                }
            }
            binding.responses.insert(id.to_string(), Instant::now());
        }
    }

    pub fn snapshot(&self, policy: CodexSessionCapacityConfig) -> SessionCapacitySnapshot {
        self.capacity
            .snapshot(&self.identity, policy, Instant::now())
    }

    /// Called at the actual upstream start, including same-account retries.
    pub fn mark_sent(&self, now: Instant) {
        let mut accounts = self.capacity.accounts.lock();
        let account = accounts.get_mut(&self.identity).expect("leased account");
        let (first_synthetic_start, session_id, parent_thread_id) = {
            let binding = account.bindings.get_mut(&self.key).expect("leased binding");
            let first_synthetic_start = self.key.0 == SessionClass::Ordinary
                && binding.last_seen.is_none()
                && binding.assignment.synthetic_subagent;
            binding.last_seen = Some(now);
            (
                first_synthetic_start,
                binding.assignment.session_id.clone(),
                binding.assignment.parent_thread_id.clone(),
            )
        };
        if first_synthetic_start {
            account.new_children.push_back(now);
        }
        if self.key.0 == SessionClass::Ordinary {
            account.refresh_ancestors(&self.key.1, parent_thread_id.as_deref(), now);
            account
                .roots
                .entry(session_id)
                .and_modify(|root| {
                    root.last_seen = now;
                    if self.assignment.parent_thread_id.is_none() {
                        root.thread_id = Some(self.assignment.thread_id.clone());
                    }
                })
                .or_insert_with(|| RootExposure {
                    owner: self.key.1.clone(),
                    thread_id: if self.assignment.synthetic_subagent {
                        self.assignment.parent_thread_id.clone()
                    } else if self.assignment.parent_thread_id.is_none() {
                        Some(self.assignment.thread_id.clone())
                    } else {
                        None
                    },
                    last_seen: now,
                    created_at: now,
                    draining_since: None,
                });
        }
    }
}

impl Drop for SessionLease {
    fn drop(&mut self) {
        let mut accounts = self.capacity.accounts.lock();
        let Some(account) = accounts.get_mut(&self.identity) else {
            return;
        };
        let Some(binding) = account.bindings.get_mut(&self.key) else {
            return;
        };
        binding.leases = binding.leases.saturating_sub(1);
        if binding.leases == 0 && binding.last_seen.is_none() {
            account.bindings.remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests;
