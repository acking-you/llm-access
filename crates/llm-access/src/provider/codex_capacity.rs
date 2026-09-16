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
use serde::Serialize;

const BINDING_RETENTION: Duration = Duration::from_secs(86_400);
// Reviews send full history. Idle bookkeeping is a bounded cache, while
// active leases remain pinned until the request finishes.
const REVIEW_BINDING_RETENTION: Duration = Duration::from_secs(3_600);
const MAX_REVIEW_BINDINGS: usize = 1_024;
const MAX_REVIEW_RESPONSES_PER_BINDING: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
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

pub(super) use llm_access_codex::request::{
    codex_account_node_id as account_node_id, CodexAccountSessionIdentity as SessionAssignment,
};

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
}

#[derive(Debug, Default)]
struct AccountSessions {
    roots: HashMap<String, RootExposure>,
    // Client-chosen thread IDs retain HashDoS-resistant hashing. Internal
    // UUID/account indexes use hashbrown's default hasher, as the dispatch cache does.
    bindings: HashMap<BindingKey, Binding, RandomState>,
    new_children: VecDeque<Instant>,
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
                    .count()
                    .saturating_mul(policy.max_children_per_root as usize)
                    .saturating_sub(mounted_sessions as usize) as u64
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
        }
    }

    fn plan(
        &self,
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
                let family = input
                    .parent
                    .as_ref()
                    .and_then(|parent| self.bindings.get(&input.binding_key(parent)))
                    .or_else(|| self.bindings.get(&input.binding_key(&input.root)));
                SessionAssignment {
                    session_id: family
                        .map(|binding| binding.assignment.session_id.clone())
                        .unwrap_or_else(|| account_node_id(identity, &input.owner, &input.root)),
                    thread_id: account_node_id(identity, &input.owner, &input.thread),
                    parent_thread_id: input
                        .parent
                        .as_ref()
                        .map(|parent| account_node_id(identity, &input.owner, parent)),
                    synthetic_subagent: false,
                }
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
        if at_target && input.mountable && !input.continuation && policy.subagent_fallback_enabled {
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
        Ok((normal, if at_target { "expanded_root" } else { "new_root" }))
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
                root.owner == owner && root.thread_id.is_some() && active_roots.contains(*id)
            })
            .filter_map(|(id, root)| {
                let children = self
                    .ordinary_bindings()
                    .filter(|binding| {
                        binding.assignment.synthetic_subagent
                            && binding.assignment.session_id == *id
                            && active_families
                                .contains(&(owner.to_owned(), binding.assignment.thread_id.clone()))
                    })
                    .count() as u64;
                let in_flight: u64 = self
                    .ordinary_bindings()
                    .filter(|binding| binding.assignment.session_id == *id)
                    .map(|binding| binding.leases)
                    .sum();
                (children < policy.max_children_per_root).then_some((id, root, children, in_flight))
            })
            .min_by(|left, right| {
                left.2
                    .cmp(&right.2)
                    .then_with(|| left.3.cmp(&right.3))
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
    accounts: Mutex<HashMap<String, AccountSessions>>,
    registry: Mutex<HashMap<String, RuntimeAccount>>,
    // Hash opaque tokens to bound memory and keep credentials out of diagnostics.
    turn_state_owners: Mutex<lru::LruCache<[u8; 32], String>>,
    pub started_at: Instant,
    pub instance_id: String,
}

impl Default for CodexSessionCapacity {
    fn default() -> Self {
        Self {
            accounts: Mutex::default(),
            registry: Mutex::default(),
            turn_state_owners: Mutex::new(lru::LruCache::new(
                std::num::NonZeroUsize::new(16_384).expect("positive cache capacity"),
            )),
            started_at: Instant::now(),
            instance_id: uuid::Uuid::new_v4().to_string(),
        }
    }
}

impl CodexSessionCapacity {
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
        if input.class == SessionClass::Ordinary
            && route.session_capacity.max_root_sessions == 0
            && !account
                .bindings
                .contains_key(&input.binding_key(&input.thread))
        {
            return Ok(());
        }
        account
            .plan(&route.rpm_identity, route.session_capacity, input, now)
            .map(|_| ())
    }

    pub fn reserve(
        self: &Arc<Self>,
        route: &ProviderCodexRoute,
        input: &SessionInput,
        now: Instant,
    ) -> Result<Option<Arc<SessionLease>>, CapacityRejection> {
        // Select and reserve the family position under one lock. A full pool
        // expands; only continuation ownership or the review cache can reject.
        let mut accounts = self.accounts.lock();
        let account = accounts.entry(route.rpm_identity.clone()).or_default();
        account.prune(now);
        let key = input.binding_key(&input.thread);
        if input.class == SessionClass::Ordinary
            && route.session_capacity.max_root_sessions == 0
            && !account.bindings.contains_key(&key)
        {
            return Ok(None);
        }
        let (assignment, decision) =
            account.plan(&route.rpm_identity, route.session_capacity, input, now)?;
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
mod tests {
    use super::*;

    fn route() -> ProviderCodexRoute {
        let mut route = super::super::tests::codex_route_for_account("capacity-a", "token");
        route.session_capacity = CodexSessionCapacityConfig {
            max_root_sessions: 1,
            window_seconds: 60,
            subagent_fallback_enabled: true,
            max_children_per_root: 2,
        };
        route
    }
    fn input(thread: &str) -> SessionInput {
        SessionInput {
            class: SessionClass::Ordinary,
            owner: "key-a".into(),
            root: thread.into(),
            thread: thread.into(),
            parent: None,
            continuation: false,
            previous_response_id: None,
            mountable: true,
        }
    }

    fn review_input(thread: &str) -> SessionInput {
        SessionInput {
            class: SessionClass::InternalReview,
            root: "root".into(),
            parent: Some("parent".into()),
            mountable: false,
            ..input(thread)
        }
    }

    #[test]
    fn reviews_preserve_parent_identity_without_consuming_or_refreshing_ordinary_capacity() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let mut route = route();
        route.session_capacity.max_children_per_root = 0;
        let now = Instant::now();
        let root = sessions
            .reserve(&route, &input("root"), now)
            .expect("admit root")
            .expect("root lease");
        root.mark_sent(now);
        drop(root);
        let later = now + Duration::from_secs(50);
        let before = sessions.snapshot(&route.rpm_identity, route.session_capacity, later);
        let review = review_input("reviewer");
        sessions
            .preview(&route, &review, later)
            .expect("review preview");
        let lease = sessions
            .reserve(&route, &review, later)
            .expect("review ignores ordinary limits")
            .expect("review lease");
        let after = sessions.snapshot(&route.rpm_identity, route.session_capacity, later);
        assert_eq!(after.roots_used, before.roots_used);
        assert_eq!(after.roots_reserved, before.roots_reserved);
        assert_eq!(after.in_flight, before.in_flight + 1);
        lease.mark_sent(later);
        assert_eq!(lease.decision, "internal_review");
        assert!(!lease.assignment.synthetic_subagent);
        assert_eq!(
            lease.assignment.session_id,
            account_node_id(&route.rpm_identity, &review.owner, "root")
        );
        assert_eq!(
            lease.assignment.thread_id,
            account_node_id(&route.rpm_identity, &review.owner, "reviewer")
        );
        assert_eq!(
            lease.assignment.parent_thread_id,
            Some(account_node_id(&route.rpm_identity, &review.owner, "parent"))
        );
        let after = sessions.snapshot(&route.rpm_identity, route.session_capacity, later);
        assert_eq!(after.next_root_expiry_ms, before.next_root_expiry_ms);
        assert_eq!(after.native_subagent_threads, 0);
        assert_eq!(after.mounted_sessions, 0);
        assert_eq!(after.new_children_in_window, 0);
        assert_eq!(
            sessions
                .reserve(&route, &input("another"), later)
                .expect("valid Codex regression fixture")
                .expect("valid Codex regression fixture")
                .decision,
            "expanded_root"
        );
        let expired = later + Duration::from_secs(10);
        assert_eq!(
            sessions
                .snapshot(&route.rpm_identity, route.session_capacity, expired)
                .roots_used,
            0,
            "active review cannot pin the ordinary root after its window expires"
        );
        assert!(sessions.reserve(&route, &input("another"), expired).is_ok());
        let again = sessions
            .reserve(&route, &review, expired)
            .expect("reuse review")
            .expect("review lease");
        assert_eq!(again.assignment, lease.assignment);
    }

    #[test]
    fn review_bindings_and_response_owners_cannot_be_reused_by_ordinary_requests() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let now = Instant::now();
        let root = sessions
            .reserve(&route, &input("occupied"), now)
            .expect("admit root")
            .expect("root lease");
        root.mark_sent(now);
        let mut review = review_input("reviewer");
        let lease = sessions
            .reserve(&route, &review, now)
            .expect("admit review")
            .expect("review lease");
        lease.mark_sent(now);
        lease.remember_response(&serde_json::json!({"id":"resp_review", "output":[]}));
        review.previous_response_id = Some("resp_review".into());
        review.continuation = true;
        assert_eq!(sessions.continuation_identity(&review), Some(route.rpm_identity.clone()));
        let mut ordinary = SessionInput {
            class: SessionClass::Ordinary,
            ..review.clone()
        };
        assert!(sessions.bound_identity(&ordinary).is_none());
        assert!(sessions.continuation_identity(&ordinary).is_none());
        assert_eq!(
            sessions
                .reserve(&route, &ordinary, now)
                .expect_err("no cross-class continuation")
                .reason,
            "session_continuation_unbound"
        );
        ordinary.continuation = false;
        ordinary.previous_response_id = None;
        let ordinary_lease = sessions
            .reserve(&route, &ordinary, now)
            .expect("valid Codex regression fixture")
            .expect("valid Codex regression fixture");
        assert_eq!(ordinary_lease.decision, "native_subagent");
        ordinary_lease.mark_sent(now);
        assert_eq!(
            sessions
                .snapshot(&route.rpm_identity, route.session_capacity, now)
                .roots_used,
            2
        );
        assert!(sessions.continuation_identity(&ordinary).is_none());
    }

    #[test]
    fn reviews_keep_leases_with_root_admission_disabled_and_rollback_unsent_bindings() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let mut route = route();
        route.session_capacity.max_root_sessions = 0;
        let now = Instant::now();
        let review = review_input("reviewer");
        let lease = sessions
            .reserve(&route, &review, now)
            .expect("admit review")
            .expect("review still gets a lease");
        drop(lease);
        assert!(sessions.accounts.lock()[&route.rpm_identity]
            .bindings
            .is_empty());
        let lease = sessions
            .reserve(&route, &review, now)
            .expect("admit review")
            .expect("review lease");
        lease.mark_sent(now);
        let assignment = lease.assignment.clone();
        drop(lease);
        let again = sessions
            .reserve(&route, &review, now)
            .expect("reuse review")
            .expect("review lease");
        assert_eq!(again.assignment, assignment);
        assert_eq!(
            sessions
                .snapshot(&route.rpm_identity, route.session_capacity, now)
                .roots_used,
            0
        );
    }

    #[test]
    fn review_cache_is_bounded_and_evicts_only_idle_reviews() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let now = Instant::now();
        let ordinary = sessions
            .reserve(&route, &input("root"), now)
            .expect("admit root")
            .expect("root lease");
        ordinary.mark_sent(now);
        drop(ordinary);
        let mut leases = Vec::new();
        for index in 0..MAX_REVIEW_BINDINGS {
            let lease = sessions
                .reserve(&route, &review_input(&format!("review-{index}")), now)
                .expect("admit review")
                .expect("review lease");
            lease.mark_sent(now);
            leases.push(lease);
        }
        let extra = review_input("extra");
        sessions
            .preview(&route, &review_input("review-0"), now)
            .expect("existing active review can reuse");
        let error = sessions
            .reserve(&route, &extra, now)
            .expect_err("active reviews cannot be evicted");
        assert_eq!(error.reason, "review_sessions_full");
        assert_eq!(error.retry_after_ms, 1_000);
        drop(leases.pop());
        let extra = sessions
            .reserve(&route, &extra, now)
            .expect("evict idle review")
            .expect("review lease");
        extra.mark_sent(now);
        {
            let accounts = sessions.accounts.lock();
            let account = &accounts[&route.rpm_identity];
            assert_eq!(account.review_bindings().count(), MAX_REVIEW_BINDINGS);
            assert_eq!(account.ordinary_bindings().count(), 1);
            assert!(!account.bindings.contains_key(
                &review_input(&format!("review-{}", MAX_REVIEW_BINDINGS - 1))
                    .binding_key(&format!("review-{}", MAX_REVIEW_BINDINGS - 1))
            ));
        }
        drop(extra);
        drop(leases);
        let later = now + REVIEW_BINDING_RETENTION;
        sessions.snapshot(&route.rpm_identity, route.session_capacity, later);
        let accounts = sessions.accounts.lock();
        assert_eq!(accounts[&route.rpm_identity].review_bindings().count(), 0);
        assert_eq!(accounts[&route.rpm_identity].ordinary_bindings().count(), 1);
    }

    #[test]
    fn review_response_ownership_is_bounded_while_active_lease_survives_expiry() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let now = Instant::now();
        let review = review_input("reviewer");
        let lease = sessions
            .reserve(&route, &review, now)
            .expect("admit review")
            .expect("review lease");
        lease.mark_sent(now);
        for index in 0..MAX_REVIEW_RESPONSES_PER_BINDING {
            lease
                .remember_response(&serde_json::json!({"id":format!("resp-{index}"), "output":[]}));
        }
        // Give the oldest entry a distinct timestamp without sleeping.
        sessions
            .accounts
            .lock()
            .get_mut(&route.rpm_identity)
            .expect("account")
            .bindings
            .get_mut(&lease.key)
            .expect("binding")
            .responses
            .insert("resp-0".into(), now - Duration::from_secs(1));
        lease.remember_response(&serde_json::json!({"id":"resp-new", "output":[]}));
        {
            let accounts = sessions.accounts.lock();
            let responses = &accounts[&route.rpm_identity].bindings[&lease.key].responses;
            assert_eq!(responses.len(), MAX_REVIEW_RESPONSES_PER_BINDING);
            assert!(!responses.contains_key("resp-0"));
            assert!(responses.contains_key("resp-new"));
        }
        let later = now + REVIEW_BINDING_RETENTION;
        assert_eq!(
            sessions
                .snapshot(&route.rpm_identity, route.session_capacity, later)
                .in_flight,
            1
        );
        drop(lease);
        assert_eq!(
            sessions
                .snapshot(&route.rpm_identity, route.session_capacity, later)
                .in_flight,
            0
        );
        assert!(sessions.accounts.lock()[&route.rpm_identity]
            .bindings
            .is_empty());
    }

    #[test]
    fn unsent_reservations_rollback_but_exposed_roots_do_not() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let mut route = route();
        route.session_capacity.subagent_fallback_enabled = false;
        let now = Instant::now();
        let lease = sessions
            .reserve(&route, &input("root"), now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        assert_eq!(
            sessions
                .snapshot(&route.rpm_identity, route.session_capacity, now)
                .roots_reserved,
            1
        );
        assert_eq!(
            sessions
                .reserve(&route, &input("other"), now)
                .expect("valid Codex regression fixture")
                .expect("valid Codex regression fixture")
                .decision,
            "expanded_root"
        );
        drop(lease);
        assert_eq!(
            sessions
                .snapshot(&route.rpm_identity, route.session_capacity, now)
                .roots_used,
            0
        );
        let lease = sessions
            .reserve(&route, &input("root"), now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        lease.mark_sent(now);
        drop(lease);
        assert_eq!(
            sessions
                .reserve(&route, &input("other"), now)
                .expect("valid Codex regression fixture")
                .expect("valid Codex regression fixture")
                .decision,
            "expanded_root"
        );
        assert!(sessions
            .reserve(&route, &input("other"), now + Duration::from_secs(60))
            .is_ok());
    }

    #[test]
    fn native_children_share_roots_and_refresh_the_exposure_window() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let now = Instant::now();
        let other = SessionInput {
            mountable: false,
            ..input("other")
        };
        let root = sessions
            .reserve(&route, &input("root"), now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        root.mark_sent(now);
        let root_id = root.assignment.session_id.clone();
        drop(root);
        let child = SessionInput {
            root: "root".into(),
            parent: Some("root".into()),
            ..input("child")
        };
        let lease = sessions
            .reserve(&route, &child, now + Duration::from_secs(50))
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        assert_eq!(lease.assignment.session_id, root_id);
        assert_ne!(lease.assignment.thread_id, root_id);
        assert_eq!(lease.assignment.parent_thread_id.as_deref(), Some(root_id.as_str()));
        lease.mark_sent(now + Duration::from_secs(50));
        drop(lease);
        assert_eq!(
            sessions
                .snapshot(
                    &route.rpm_identity,
                    route.session_capacity,
                    now + Duration::from_secs(60)
                )
                .roots_used,
            1
        );
        assert_eq!(
            sessions
                .reserve(&route, &other, now + Duration::from_secs(60))
                .expect("valid Codex regression fixture")
                .expect("valid Codex regression fixture")
                .decision,
            "expanded_root"
        );
        assert!(sessions
            .reserve(&route, &other, now + Duration::from_secs(110))
            .is_ok());
    }

    #[test]
    fn overflow_has_distinct_threads_stable_reuse_and_caller_isolation() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let now = Instant::now();
        let root = sessions
            .reserve(&route, &input("root"), now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        root.mark_sent(now);
        sessions
            .preview(&route, &input("extra"), now)
            .expect("child preview");
        let child = sessions
            .reserve(&route, &input("extra"), now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        child.mark_sent(now);
        assert_eq!(child.assignment.session_id, root.assignment.session_id);
        assert_ne!(child.assignment.thread_id, root.assignment.thread_id);
        assert!(child.assignment.synthetic_subagent);
        let again = sessions
            .reserve(&route, &input("extra"), now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        assert_eq!(again.assignment, child.assignment);
        let descendant = SessionInput {
            root: "extra".into(),
            parent: Some("extra".into()),
            ..input("grandchild")
        };
        let descendant = sessions
            .reserve(&route, &descendant, now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        assert_eq!(descendant.assignment.session_id, root.assignment.session_id);
        assert_eq!(
            descendant.assignment.parent_thread_id.as_deref(),
            Some(child.assignment.thread_id.as_str())
        );
        let foreign = SessionInput {
            owner: "key-b".into(),
            ..input("foreign")
        };
        let foreign = sessions
            .reserve(&route, &foreign, now)
            .expect("valid Codex regression fixture")
            .expect("valid Codex regression fixture");
        assert_eq!(foreign.decision, "expanded_root");
        assert_ne!(foreign.assignment.session_id, root.assignment.session_id);
        assert!(foreign.assignment.parent_thread_id.is_none());
        assert_eq!(
            sessions
                .snapshot(&route.rpm_identity, route.session_capacity, now)
                .new_children_in_window,
            1
        );
    }

    #[test]
    fn synthetic_children_reference_the_root_thread_not_a_distinct_session_id() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let now = Instant::now();
        let root = sessions
            .reserve(
                &route,
                &SessionInput {
                    root: "session".into(),
                    ..input("root-thread")
                },
                now,
            )
            .expect("valid Codex regression fixture")
            .expect("valid Codex regression fixture");
        root.mark_sent(now);
        let child = sessions
            .reserve(&route, &input("independent"), now)
            .expect("valid Codex regression fixture")
            .expect("valid Codex regression fixture");
        assert_eq!(child.assignment.session_id, root.assignment.session_id);
        assert_eq!(child.assignment.parent_thread_id.as_ref(), Some(&root.assignment.thread_id));
        assert_ne!(child.assignment.parent_thread_id.as_ref(), Some(&root.assignment.session_id));
    }

    #[test]
    fn an_orphan_native_child_never_becomes_a_synthetic_host() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let now = Instant::now();
        let native = sessions
            .reserve(
                &route,
                &SessionInput {
                    root: "unobserved-root".into(),
                    parent: Some("native-parent".into()),
                    ..input("native-child")
                },
                now,
            )
            .expect("valid Codex regression fixture")
            .expect("valid Codex regression fixture");
        native.mark_sent(now);
        let next = sessions
            .reserve(&route, &input("independent"), now)
            .expect("valid Codex regression fixture")
            .expect("valid Codex regression fixture");
        assert_eq!(next.decision, "expanded_root");
        assert!(next.assignment.parent_thread_id.is_none());
    }

    #[test]
    fn fills_root_target_then_children_and_expands_without_synthetic_descendants() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let mut route = route();
        route.session_capacity.max_root_sessions = 2;
        route.session_capacity.max_children_per_root = 1;
        let now = Instant::now();
        let mut roots = Vec::new();
        for thread in ["first", "second"] {
            let lease = sessions
                .reserve(&route, &input(thread), now)
                .expect("reserve")
                .expect("lease");
            assert_eq!(lease.decision, "new_root");
            roots.push(lease.assignment.thread_id.clone());
            lease.mark_sent(now);
        }
        let a = sessions
            .reserve(&route, &input("a"), now)
            .expect("reserve")
            .expect("lease");
        let b = sessions
            .reserve(&route, &input("b"), now)
            .expect("reserve")
            .expect("lease");
        assert!(a.assignment.synthetic_subagent && b.assignment.synthetic_subagent);
        assert_ne!(a.assignment.session_id, b.assignment.session_id);
        for lease in [&a, &b] {
            assert!(roots.contains(
                lease
                    .assignment
                    .parent_thread_id
                    .as_ref()
                    .expect("direct parent")
            ));
        }
        let expanded = sessions
            .reserve(&route, &input("overflow"), now)
            .expect("reserve")
            .expect("lease");
        assert_eq!(expanded.decision, "expanded_root");
        assert!(!expanded.assignment.synthetic_subagent);
        drop(expanded);
        drop(a);
        let replacement = sessions
            .reserve(&route, &input("replacement"), now)
            .expect("reserve")
            .expect("lease");
        assert!(replacement.assignment.synthetic_subagent, "unsent child releases its slot");
    }

    #[test]
    fn burst_expands_roots_instead_of_rejecting_child_creation() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let now = Instant::now();
        let mut roots = HashSet::new();
        for index in 0..40 {
            let lease = sessions
                .reserve(&route, &input(&format!("thread-{index}")), now)
                .expect("packing is not admission")
                .expect("lease");
            if !lease.assignment.synthetic_subagent {
                roots.insert(lease.assignment.thread_id.clone());
            } else {
                assert!(roots.contains(
                    lease
                        .assignment
                        .parent_thread_id
                        .as_ref()
                        .expect("root parent")
                ));
            }
            lease.mark_sent(now);
        }
        assert_eq!(roots.len(), 14);
        assert_eq!(
            sessions
                .snapshot(&route.rpm_identity, route.session_capacity, now)
                .new_children_in_window,
            26
        );
    }

    #[test]
    fn another_caller_opens_its_own_root_instead_of_mounting_foreign_history() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let mut route = route();
        route.session_capacity.max_root_sessions = 2;
        let now = Instant::now();
        let root = sessions
            .reserve(&route, &input("root"), now)
            .expect("reserve result")
            .expect("reserve lease");
        root.mark_sent(now);
        let other = SessionInput {
            owner: "key-b".into(),
            ..input("other")
        };
        let lease = sessions
            .reserve(&route, &other, now)
            .expect("reserve result")
            .expect("reserve lease");
        assert_eq!(lease.decision, "new_root");
        assert_ne!(lease.assignment.session_id, root.assignment.session_id);
    }

    #[test]
    fn chooses_the_root_with_fewer_subagents_before_considering_recency() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let mut route = route();
        route.session_capacity.max_root_sessions = 2;
        route.session_capacity.max_children_per_root = 4;
        let now = Instant::now();
        let first = sessions
            .reserve(&route, &input("first-root"), now)
            .expect("reserve result")
            .expect("reserve lease");
        let first_id = first.assignment.session_id.clone();
        first.mark_sent(now);
        let second_input = SessionInput {
            mountable: false,
            ..input("second-root")
        };
        let second = sessions
            .reserve(&route, &second_input, now + Duration::from_millis(1))
            .expect("reserve result")
            .expect("reserve lease");
        let second_id = second.assignment.session_id.clone();
        second.mark_sent(now + Duration::from_millis(1));
        drop(first);
        drop(second);

        let first_child = sessions
            .reserve(&route, &input("first-child"), now + Duration::from_millis(2))
            .expect("reserve result")
            .expect("reserve lease");
        let chosen_root = first_child.assignment.session_id.clone();
        assert!([&first_id, &second_id].contains(&&chosen_root));
        first_child.mark_sent(now + Duration::from_millis(2));
        drop(first_child);
        let second_child = sessions
            .reserve(&route, &input("second-child"), now + Duration::from_millis(3))
            .expect("reserve result")
            .expect("reserve lease");
        assert_ne!(second_child.assignment.session_id, chosen_root);
        assert!(second_child.assignment.synthetic_subagent);
    }

    #[test]
    fn returning_idle_child_keeps_identity_when_its_slot_has_been_reused() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let mut route = route();
        route.session_capacity.max_children_per_root = 1;
        let now = Instant::now();
        let root = sessions
            .reserve(&route, &input("root"), now)
            .expect("reserve")
            .expect("lease");
        root.mark_sent(now);
        let child = sessions
            .reserve(&route, &input("child"), now)
            .expect("reserve")
            .expect("lease");
        let identity = child.assignment.clone();
        child.mark_sent(now);
        drop(child);
        let later = now + Duration::from_secs(61);
        let replacement = sessions
            .reserve(&route, &input("replacement"), later)
            .expect("reserve")
            .expect("lease");
        replacement.mark_sent(later);
        assert!(replacement.assignment.synthetic_subagent);
        let returning = sessions
            .reserve(&route, &input("child"), later)
            .expect("stable identity")
            .expect("lease");
        assert_eq!(returning.assignment, identity);
    }

    #[test]
    fn pinned_child_keeps_root_active_but_full_pool_can_expand() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let mut route = route();
        route.session_capacity.max_children_per_root = 1;
        let now = Instant::now();
        let root = sessions
            .reserve(&route, &input("root"), now)
            .expect("reserve")
            .expect("lease");
        root.mark_sent(now);
        drop(root);
        let child = sessions
            .reserve(&route, &input("child"), now)
            .expect("reserve")
            .expect("lease");
        child.mark_sent(now);
        let later = now + Duration::from_secs(120);
        assert_eq!(
            sessions
                .snapshot(&route.rpm_identity, route.session_capacity, later)
                .roots_used,
            1
        );
        let expanded = sessions
            .reserve(&route, &input("other"), later)
            .expect("expand")
            .expect("lease");
        assert_eq!(expanded.decision, "expanded_root");
        assert_ne!(expanded.assignment.session_id, child.assignment.session_id);
    }

    #[test]
    fn active_native_descendant_pins_its_synthetic_family_without_another_slot() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let mut route = route();
        route.session_capacity.max_children_per_root = 1;
        let now = Instant::now();
        let root = sessions
            .reserve(&route, &input("root"), now)
            .expect("reserve")
            .expect("lease");
        root.mark_sent(now);
        drop(root);
        let child = sessions
            .reserve(&route, &input("child"), now)
            .expect("reserve")
            .expect("lease");
        let identity = child.assignment.clone();
        child.mark_sent(now);
        drop(child);
        let descendant = SessionInput {
            root: "child".into(),
            parent: Some("child".into()),
            ..input("native-descendant")
        };
        let native = sessions
            .reserve(&route, &descendant, now + Duration::from_secs(50))
            .expect("native family")
            .expect("lease");
        native.mark_sent(now + Duration::from_secs(50));
        assert!(!native.assignment.synthetic_subagent);
        assert_eq!(native.assignment.session_id, identity.session_id);
        assert_eq!(native.assignment.parent_thread_id.as_ref(), Some(&identity.thread_id));
        let later = now + BINDING_RETENTION + Duration::from_secs(100);
        let next = sessions
            .reserve(&route, &input("next"), later)
            .expect("expand")
            .expect("lease");
        assert_eq!(next.decision, "expanded_root");
    }

    #[test]
    fn continuation_needs_a_sent_binding_and_never_reparents() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let now = Instant::now();
        let continuation = SessionInput {
            continuation: true,
            ..input("root")
        };
        assert_eq!(
            sessions
                .reserve(&route, &continuation, now)
                .expect_err("capacity must reject")
                .reason,
            "session_continuation_unbound"
        );
        let root = sessions
            .reserve(&route, &input("root"), now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        assert!(sessions.reserve(&route, &continuation, now).is_err());
        root.mark_sent(now);
        let resumed = sessions
            .reserve(&route, &continuation, now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        assert_eq!(resumed.assignment, root.assignment);
    }

    #[test]
    fn concurrent_unsent_roots_expand_without_becoming_hosts() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let start = Arc::new(std::sync::Barrier::new(16));
        let finish = Arc::new(std::sync::Barrier::new(16));
        let handles = (0..16)
            .map(|index| {
                let sessions = sessions.clone();
                let mut route = route.clone();
                route.account_name = format!("alias-{index}");
                let start = start.clone();
                let finish = finish.clone();
                std::thread::spawn(move || {
                    start.wait();
                    let lease = sessions.reserve(
                        &route,
                        &input(&format!("thread-{index}")),
                        Instant::now(),
                    );
                    let accepted = lease.is_ok();
                    finish.wait();
                    accepted
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(
            handles
                .into_iter()
                .map(|handle| handle.join().expect("capacity test fixture") as usize)
                .sum::<usize>(),
            16
        );
    }

    #[test]
    fn deleting_an_alias_releases_its_policy_without_resetting_exposure() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let narrow = route();
        let mut wide = narrow.clone();
        wide.account_name = "capacity-alias".into();
        wide.session_capacity.max_root_sessions = 5;
        sessions.register_routes(&[narrow.clone(), wide.clone()]);
        let mut effective = vec![wide.clone()];
        sessions.normalize_routes(&mut effective);
        assert_eq!(effective[0].session_capacity.max_root_sessions, 1);
        let lease = sessions
            .reserve(&narrow, &input("root"), Instant::now())
            .expect("reserve root")
            .expect("enabled policy");
        lease.mark_sent(Instant::now());
        drop(lease);
        sessions.unregister(&narrow.account_name);
        sessions.normalize_routes(&mut effective);
        assert_eq!(effective[0].session_capacity.max_root_sessions, 5);
        assert_eq!(
            sessions
                .snapshot(&wide.rpm_identity, wide.session_capacity, Instant::now())
                .roots_used,
            1
        );
    }

    #[test]
    fn disabling_limits_allows_idle_mounts_to_keep_their_identity() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let mut route = route();
        route.session_capacity.max_children_per_root = 1;
        let now = Instant::now();
        let root = sessions
            .reserve(&route, &input("root"), now)
            .expect("root capacity")
            .expect("root lease");
        root.mark_sent(now);
        let old = sessions
            .reserve(&route, &input("old"), now)
            .expect("child capacity")
            .expect("child lease");
        let assignment = old.assignment.clone();
        old.mark_sent(now);
        drop(old);
        let later = now + Duration::from_secs(70);
        let new = sessions
            .reserve(&route, &input("new"), later)
            .expect("expired child position")
            .expect("new lease");
        new.mark_sent(later);
        assert_eq!(
            sessions
                .reserve(&route, &input("old"), later)
                .expect("valid Codex regression fixture")
                .expect("valid Codex regression fixture")
                .assignment,
            assignment
        );
        route.session_capacity.max_root_sessions = 0;
        let resumed = sessions
            .reserve(&route, &input("old"), later)
            .expect("limits disabled")
            .expect("stable lease");
        assert_eq!(resumed.assignment, assignment);
    }

    #[test]
    fn increasing_window_keeps_prior_exposure_and_disabling_keeps_bindings() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let mut route = route();
        route.session_capacity.subagent_fallback_enabled = false;
        let now = Instant::now();
        let root = sessions
            .reserve(&route, &input("root"), now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        root.mark_sent(now);
        let assignment = root.assignment.clone();
        drop(root);
        assert_eq!(
            sessions
                .snapshot(
                    &route.rpm_identity,
                    route.session_capacity,
                    now + Duration::from_secs(70)
                )
                .roots_used,
            0
        );
        route.session_capacity.window_seconds = 120;
        assert_eq!(
            sessions
                .snapshot(
                    &route.rpm_identity,
                    route.session_capacity,
                    now + Duration::from_secs(70)
                )
                .roots_used,
            1
        );
        route.session_capacity.max_root_sessions = 0;
        let root = sessions
            .reserve(&route, &input("root"), now + Duration::from_secs(70))
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        assert_eq!(assignment, root.assignment);
        assert!(sessions
            .reserve(&route, &input("unlimited"), now)
            .expect("capacity test fixture")
            .is_none());
    }
}
