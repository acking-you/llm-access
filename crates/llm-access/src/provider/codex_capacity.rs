//! Account-scoped session admission. Exposure history is independent of binding
//! eviction.
//!
//! ```text
//! registry[local account name]             accounts[upstream rpm_identity]
//!   alias A ─┐                              ├─ roots[wire root ID]
//!   alias B ─┴─ intersect policies ──────────┤    owner + last upstream start
//!                                           ├─ bindings[(gateway key, client thread)]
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
//! `reserve` repeats the preview and updates the binding under the same lock.
//! Active leases pin roots even after the clock window would have expired.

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

#[derive(Debug, Clone)]
pub(super) struct SessionInput {
    pub owner: String,
    pub root: String,
    pub thread: String,
    pub parent: Option<String>,
    pub continuation: bool,
    pub previous_response_id: Option<String>,
    pub mountable: bool,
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
    pub in_flight: u64,
    pub next_root_expiry_ms: Option<u64>,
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
    last_seen: Instant,
}

#[derive(Debug, Default)]
struct AccountSessions {
    roots: HashMap<String, RootExposure>,
    // Client-chosen thread IDs retain HashDoS-resistant hashing. Internal
    // UUID/account indexes use hashbrown's default hasher, as the dispatch cache does.
    bindings: HashMap<(String, String), Binding, RandomState>,
    new_children: VecDeque<Instant>,
}

impl AccountSessions {
    fn prune(&mut self, now: Instant) {
        // Retain the longest supported exposure window: increasing a live policy
        // must not forget upstream starts already observed under a shorter window.
        self.bindings.retain(|_, binding| {
            binding.leases > 0
                || binding
                    .last_seen
                    .is_some_and(|seen| now.saturating_duration_since(seen) < BINDING_RETENTION)
        });
        self.roots
            .retain(|_, root| now.saturating_duration_since(root.last_seen) < BINDING_RETENTION);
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
                self.bindings
                    .values()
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

    fn snapshot(
        &self,
        policy: CodexSessionCapacityConfig,
        now: Instant,
    ) -> SessionCapacitySnapshot {
        let window = Duration::from_secs(policy.window_seconds);
        let active_roots = self.active_roots(policy, now);
        let reserved_roots: HashSet<_> = self
            .bindings
            .values()
            .filter(|binding| {
                binding.leases > 0
                    && self
                        .roots
                        .get(&binding.assignment.session_id)
                        .is_none_or(|root| now.saturating_duration_since(root.last_seen) >= window)
            })
            .map(|binding| &binding.assignment.session_id)
            .collect();
        SessionCapacitySnapshot {
            roots_used: active_roots.len() as u64,
            roots_reserved: reserved_roots.len() as u64,
            mounted_sessions: self
                .bindings
                .values()
                .filter(|binding| {
                    binding.assignment.synthetic_subagent
                        && Self::child_active(binding, window, now)
                })
                .count() as u64,
            native_subagent_threads: self
                .bindings
                .values()
                .filter(|binding| {
                    !binding.assignment.synthetic_subagent
                        && binding.assignment.parent_thread_id.is_some()
                        && Self::child_active(binding, window, now)
                })
                .count() as u64,
            new_children_in_window: self
                .new_children
                .iter()
                .filter(|seen| now.saturating_duration_since(**seen) < window)
                .count() as u64,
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
        overflow: bool,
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
        let existing = self
            .bindings
            .get(&(input.owner.clone(), input.thread.clone()));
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
                    .and_then(|parent| self.bindings.get(&(input.owner.clone(), parent.clone())))
                    .or_else(|| {
                        self.bindings
                            .get(&(input.owner.clone(), input.root.clone()))
                    });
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
        let window = Duration::from_secs(policy.window_seconds);
        if active_roots.contains(&normal.session_id)
            || policy.max_root_sessions == 0
            || snapshot.roots_used < policy.max_root_sessions
        {
            // Re-entering an idle mounted binding must also respect current child limits.
            if policy.max_root_sessions > 0
                && normal.synthetic_subagent
                && existing.is_some_and(|binding| !Self::child_active(binding, window, now))
            {
                let used = self
                    .bindings
                    .values()
                    .filter(|binding| {
                        binding.assignment.synthetic_subagent
                            && binding.assignment.session_id == normal.session_id
                            && Self::child_active(binding, window, now)
                    })
                    .count() as u64;
                if used >= policy.max_children_per_root {
                    return Err(reject("session_children_full"));
                }
            }
            return Ok((
                normal,
                if existing.is_some() {
                    "reuse"
                } else if input.parent.is_some() {
                    "native_subagent"
                } else {
                    "new_root"
                },
            ));
        }
        // Existing identities cannot be reparented, even when sent full history.
        if existing.is_some()
            || input.continuation
            || !input.mountable
            || input.parent.is_some()
            || !overflow
            || !policy.subagent_fallback_enabled
        {
            return Err(reject("session_roots_full"));
        }
        let pending_children = self
            .bindings
            .values()
            .filter(|binding| binding.assignment.synthetic_subagent && binding.last_seen.is_none())
            .count() as u64;
        if snapshot.new_children_in_window + pending_children >= policy.max_new_children_per_window
        {
            return Err(reject("session_new_children_limit"));
        }
        // A host must have actually been exposed, belong to this caller, and
        // still be inside the window. Never attach another caller's history.
        let host = self
            .roots
            .iter()
            .filter(|(id, root)| root.owner == input.owner && active_roots.contains(*id))
            .filter_map(|(id, root)| {
                let children = self
                    .bindings
                    .values()
                    .filter(|binding| {
                        binding.assignment.synthetic_subagent
                            && binding.assignment.session_id == *id
                            && Self::child_active(binding, window, now)
                    })
                    .count() as u64;
                (children < policy.max_children_per_root).then_some((id, children, root.last_seen))
            })
            .min_by(|left, right| {
                left.1
                    .cmp(&right.1)
                    .then_with(|| left.2.cmp(&right.2))
                    .then_with(|| left.0.cmp(right.0))
            });
        let Some((host, _, _)) = host else {
            return Err(reject("session_no_eligible_host"));
        };
        Ok((
            SessionAssignment {
                session_id: host.clone(),
                thread_id: normal.thread_id,
                parent_thread_id: Some(host.clone()),
                synthetic_subagent: true,
            },
            "subagent_fallback",
        ))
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

    pub fn preview(
        &self,
        route: &ProviderCodexRoute,
        input: &SessionInput,
        overflow: bool,
        now: Instant,
    ) -> Result<(), CapacityRejection> {
        let mut accounts = self.accounts.lock();
        let account = accounts.entry(route.rpm_identity.clone()).or_default();
        account.prune(now);
        if route.session_capacity.max_root_sessions == 0
            && !account
                .bindings
                .contains_key(&(input.owner.clone(), input.thread.clone()))
        {
            return Ok(());
        }
        account
            .plan(&route.rpm_identity, route.session_capacity, input, overflow, now)
            .map(|_| ())
    }

    pub fn reserve(
        self: &Arc<Self>,
        route: &ProviderCodexRoute,
        input: &SessionInput,
        overflow: bool,
        now: Instant,
    ) -> Result<Option<Arc<SessionLease>>, CapacityRejection> {
        // preview ── unlock ── await account permit ── reserve
        //                                             └─ lock: recheck + increment
        // A preview is advisory: another request may reserve the last slot
        // while this caller waits. Only the recheck below commits admission.
        let mut accounts = self.accounts.lock();
        let account = accounts.entry(route.rpm_identity.clone()).or_default();
        account.prune(now);
        let key = (input.owner.clone(), input.thread.clone());
        if route.session_capacity.max_root_sessions == 0 && !account.bindings.contains_key(&key) {
            return Ok(None);
        }
        let (assignment, decision) =
            account.plan(&route.rpm_identity, route.session_capacity, input, overflow, now)?;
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
                    .get(&(input.owner.clone(), input.thread.clone()))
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
                .get(&(input.owner.clone(), input.thread.clone()))
                .filter(|binding| {
                    binding
                        .responses
                        .get(response_id)
                        .is_some_and(|seen| seen.elapsed() < BINDING_RETENTION)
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
    key: (String, String),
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
                .retain(|_, seen| seen.elapsed() < BINDING_RETENTION);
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
        let binding = account.bindings.get_mut(&self.key).expect("leased binding");
        if binding.last_seen.is_none() && binding.assignment.synthetic_subagent {
            account.new_children.push_back(now);
        }
        binding.last_seen = Some(now);
        account
            .roots
            .insert(binding.assignment.session_id.clone(), RootExposure {
                owner: self.key.0.clone(),
                last_seen: now,
            });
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
            max_new_children_per_window: 2,
        };
        route
    }
    fn input(thread: &str) -> SessionInput {
        SessionInput {
            owner: "key-a".into(),
            root: thread.into(),
            thread: thread.into(),
            parent: None,
            continuation: false,
            previous_response_id: None,
            mountable: true,
        }
    }

    #[test]
    fn unsent_reservations_rollback_but_exposed_roots_do_not() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let now = Instant::now();
        let lease = sessions
            .reserve(&route, &input("root"), false, now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        assert_eq!(
            sessions
                .snapshot(&route.rpm_identity, route.session_capacity, now)
                .roots_reserved,
            1
        );
        assert!(sessions
            .reserve(&route, &input("other"), false, now)
            .is_err());
        drop(lease);
        assert_eq!(
            sessions
                .snapshot(&route.rpm_identity, route.session_capacity, now)
                .roots_used,
            0
        );
        let lease = sessions
            .reserve(&route, &input("root"), false, now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        lease.mark_sent(now);
        drop(lease);
        assert!(sessions
            .reserve(&route, &input("other"), false, now)
            .is_err());
        assert!(sessions
            .reserve(&route, &input("other"), false, now + Duration::from_secs(60))
            .is_ok());
    }

    #[test]
    fn native_children_share_roots_and_refresh_the_exposure_window() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let now = Instant::now();
        let root = sessions
            .reserve(&route, &input("root"), false, now)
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
            .reserve(&route, &child, false, now + Duration::from_secs(50))
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        assert_eq!(lease.assignment.session_id, root_id);
        assert_ne!(lease.assignment.thread_id, root_id);
        assert_eq!(lease.assignment.parent_thread_id.as_deref(), Some(root_id.as_str()));
        lease.mark_sent(now + Duration::from_secs(50));
        drop(lease);
        assert!(sessions
            .reserve(&route, &input("other"), false, now + Duration::from_secs(60))
            .is_err());
        assert!(sessions
            .reserve(&route, &input("other"), false, now + Duration::from_secs(110))
            .is_ok());
    }

    #[test]
    fn overflow_has_distinct_threads_stable_reuse_and_caller_isolation() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let now = Instant::now();
        let root = sessions
            .reserve(&route, &input("root"), false, now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        root.mark_sent(now);
        assert!(sessions
            .reserve(&route, &input("extra"), false, now)
            .is_err());
        let child = sessions
            .reserve(&route, &input("extra"), true, now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        child.mark_sent(now);
        assert_eq!(child.assignment.session_id, root.assignment.session_id);
        assert_ne!(child.assignment.thread_id, root.assignment.thread_id);
        assert!(child.assignment.synthetic_subagent);
        let again = sessions
            .reserve(&route, &input("extra"), false, now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        assert_eq!(again.assignment, child.assignment);
        let descendant = SessionInput {
            root: "extra".into(),
            parent: Some("extra".into()),
            ..input("grandchild")
        };
        let descendant = sessions
            .reserve(&route, &descendant, false, now)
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
        assert_eq!(
            sessions
                .reserve(&route, &foreign, true, now)
                .expect_err("capacity must reject")
                .reason,
            "session_no_eligible_host"
        );
        assert_eq!(
            sessions
                .snapshot(&route.rpm_identity, route.session_capacity, now)
                .new_children_in_window,
            1
        );
    }

    #[test]
    fn overflow_children_and_creation_rate_are_independent_caps() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let mut route = route();
        route.session_capacity.max_children_per_root = 1;
        let now = Instant::now();
        let root = sessions
            .reserve(&route, &input("root"), false, now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        root.mark_sent(now);
        let child = sessions
            .reserve(&route, &input("one"), true, now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        child.mark_sent(now);
        drop(child);
        assert_eq!(
            sessions
                .reserve(&route, &input("two"), true, now)
                .expect_err("capacity must reject")
                .reason,
            "session_no_eligible_host"
        );
        route.session_capacity.max_children_per_root = 4;
        route.session_capacity.max_new_children_per_window = 1;
        assert_eq!(
            sessions
                .reserve(&route, &input("two"), true, now)
                .expect_err("capacity must reject")
                .reason,
            "session_new_children_limit"
        );
        assert_eq!(
            sessions
                .snapshot(&route.rpm_identity, route.session_capacity, now)
                .roots_used,
            1
        );
    }

    #[test]
    fn root_cannot_expire_while_a_child_is_pinned() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let now = Instant::now();
        let root = sessions
            .reserve(&route, &input("root"), false, now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        root.mark_sent(now);
        drop(root);
        let child = sessions
            .reserve(&route, &input("extra"), true, now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        child.mark_sent(now);
        assert!(sessions
            .reserve(&route, &input("other"), false, now + Duration::from_secs(120))
            .is_err());
        drop(child);
        assert!(sessions
            .reserve(&route, &input("other"), false, now + Duration::from_secs(120))
            .is_ok());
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
                .reserve(&route, &continuation, true, now)
                .expect_err("capacity must reject")
                .reason,
            "session_continuation_unbound"
        );
        let root = sessions
            .reserve(&route, &input("root"), false, now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        assert!(sessions.reserve(&route, &continuation, true, now).is_err());
        root.mark_sent(now);
        let resumed = sessions
            .reserve(&route, &continuation, true, now)
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        assert_eq!(resumed.assignment, root.assignment);
    }

    #[test]
    fn account_aliases_cannot_race_past_root_capacity() {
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
                        false,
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
            1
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
            .reserve(&narrow, &input("root"), false, Instant::now())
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
            .reserve(&route, &input("root"), false, now)
            .expect("root capacity")
            .expect("root lease");
        root.mark_sent(now);
        let old = sessions
            .reserve(&route, &input("old"), true, now)
            .expect("child capacity")
            .expect("child lease");
        let assignment = old.assignment.clone();
        old.mark_sent(now);
        drop(old);
        let later = now + Duration::from_secs(70);
        let new = sessions
            .reserve(&route, &input("new"), true, later)
            .expect("expired child position")
            .expect("new lease");
        new.mark_sent(later);
        assert!(sessions
            .reserve(&route, &input("old"), false, later)
            .is_err());
        route.session_capacity.max_root_sessions = 0;
        let resumed = sessions
            .reserve(&route, &input("old"), false, later)
            .expect("limits disabled")
            .expect("stable lease");
        assert_eq!(resumed.assignment, assignment);
    }

    #[test]
    fn increasing_window_keeps_prior_exposure_and_disabling_keeps_bindings() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let mut route = route();
        let now = Instant::now();
        let root = sessions
            .reserve(&route, &input("root"), false, now)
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
        assert!(sessions
            .reserve(&route, &input("other"), false, now + Duration::from_secs(70))
            .is_err());
        route.session_capacity.max_root_sessions = 0;
        let root = sessions
            .reserve(&route, &input("root"), false, now + Duration::from_secs(70))
            .expect("capacity test fixture")
            .expect("capacity test fixture");
        assert_eq!(assignment, root.assignment);
        assert!(sessions
            .reserve(&route, &input("unlimited"), false, now)
            .expect("capacity test fixture")
            .is_none());
    }
}
