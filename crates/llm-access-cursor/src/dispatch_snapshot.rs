//! Small immutable key and route snapshot for the Cursor/Grok data plane.
//!
//! Cursor and Grok pools intentionally contain only a few accounts. The
//! process therefore rebuilds the complete dispatch view at a low frequency
//! and serves every normal request from local memory. Postgres remains the
//! source of truth, but it is never consulted on the request path.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use arc_swap::ArcSwap;
use llm_access_core::store::{
    AdminCursorAccountStore, AdminKey, AdminKeyStore, AuthenticatedKey, CursorUpstream,
    PROTOCOL_ANTHROPIC, PROVIDER_CURSOR, ProviderCursorRoute, ProviderRouteStore,
};
use llm_access_support::provider_auth::{
    ProviderAccessRequirement, ProviderAuthError, validate_provider_key,
};
use serde::Serialize;
use sha2::{Digest, Sha256};

/// The shortest allowed automatic snapshot refresh interval.
pub const MIN_REFRESH_INTERVAL: Duration = Duration::from_secs(30 * 60);

#[derive(Debug, Clone)]
struct DispatchEntry {
    key: AuthenticatedKey,
    routes: Arc<[ProviderCursorRoute]>,
}

#[derive(Debug, Clone, Default)]
struct DispatchSnapshot {
    by_hash: HashMap<String, Arc<DispatchEntry>>,
    by_key_id: HashMap<String, Arc<DispatchEntry>>,
    models: Arc<[(String, String)]>,
    account_models: HashMap<String, Arc<[String]>>,
    loaded_at_ms: i64,
}

/// Safe operational summary of the active local snapshot.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct CursorDispatchSnapshotStats {
    /// Monotonic successful refresh generation.
    pub generation: u64,
    /// Number of Cursor keys in the snapshot.
    pub key_count: usize,
    /// Total resolved account routes across all keys.
    pub route_count: usize,
    /// Account-entitled model ids available to `/v1/models`.
    pub model_count: usize,
    /// Unix timestamp of the successful load.
    pub loaded_at_ms: i64,
}

/// Postgres-backed loader used only by startup and refresh operations.
#[derive(Clone)]
pub struct CursorDispatchSource {
    keys: Arc<dyn AdminKeyStore>,
    routes: Arc<dyn ProviderRouteStore>,
    accounts: Arc<dyn AdminCursorAccountStore>,
    allowed_upstreams: Arc<[CursorUpstream]>,
}

impl CursorDispatchSource {
    /// Assemble a source from the shared administrative and route stores.
    pub fn new(
        keys: Arc<dyn AdminKeyStore>,
        routes: Arc<dyn ProviderRouteStore>,
        accounts: Arc<dyn AdminCursorAccountStore>,
    ) -> Self {
        Self {
            keys,
            routes,
            accounts,
            allowed_upstreams: Arc::from([
                CursorUpstream::Cursor,
                CursorUpstream::Grok,
                CursorUpstream::GrokBot,
                CursorUpstream::Antigravity,
            ]),
        }
    }

    /// Assemble a source scoped to one binary's provider set.
    pub fn new_for_upstreams(
        keys: Arc<dyn AdminKeyStore>,
        routes: Arc<dyn ProviderRouteStore>,
        accounts: Arc<dyn AdminCursorAccountStore>,
        allowed_upstreams: &[CursorUpstream],
    ) -> Self {
        Self {
            keys,
            routes,
            accounts,
            allowed_upstreams: allowed_upstreams.to_vec().into(),
        }
    }

    async fn load(&self) -> anyhow::Result<DispatchSnapshot> {
        let keys = self.keys.list_admin_keys().await?;
        let mut snapshot = DispatchSnapshot {
            loaded_at_ms: now_ms(),
            ..DispatchSnapshot::default()
        };
        for admin_key in keys
            .into_iter()
            .filter(|key| key.provider_type == PROVIDER_CURSOR)
        {
            let key_hash = admin_key.key_hash.clone();
            let key = authenticated_key(admin_key);
            let routes = self
                .routes
                .resolve_cursor_route_candidates(&key)
                .await?
                .into_iter()
                .filter(|route| self.allowed_upstreams.contains(&route.upstream_provider))
                .collect::<Vec<_>>();
            let entry = Arc::new(DispatchEntry {
                key: key.clone(),
                routes: routes.into(),
            });
            snapshot.by_hash.insert(key_hash, Arc::clone(&entry));
            snapshot.by_key_id.insert(key.key_id.clone(), entry);
        }
        let mut models = std::collections::BTreeSet::new();
        for account in self
            .accounts
            .list_admin_cursor_accounts()
            .await?
            .into_iter()
            .filter(|account| {
                account.status == "active"
                    && self.allowed_upstreams.contains(&account.upstream_provider)
            })
        {
            let provider = match account.upstream_provider {
                CursorUpstream::Cursor => "cursor",
                CursorUpstream::Grok => "grok",
                CursorUpstream::GrokBot => "grok_bot",
                CursorUpstream::Antigravity => "antigravity",
            };
            if let Some(upstream) = account.upstream_snapshot {
                snapshot.account_models.insert(
                    account.name,
                    upstream
                        .models
                        .iter()
                        .flat_map(|model| {
                            std::iter::once(model.model_id.clone()).chain(model.aliases.clone())
                        })
                        .collect::<Vec<_>>()
                        .into(),
                );
                models.extend(upstream.models.into_iter().map(|model| {
                    (
                        if provider == "grok_bot" {
                            format!("grok-bot:{}", model.model_id)
                        } else {
                            model.model_id
                        },
                        provider.to_string(),
                    )
                }));
            }
        }
        snapshot.models = models.into_iter().collect::<Vec<_>>().into();
        Ok(snapshot)
    }
}

/// Atomically replaceable, last-good local dispatch snapshot.
pub struct CursorDispatchCache {
    source: CursorDispatchSource,
    snapshot: ArcSwap<DispatchSnapshot>,
    generation: AtomicU64,
    refresh_lock: tokio::sync::Mutex<()>,
}

impl CursorDispatchCache {
    /// Load the initial snapshot. Startup fails instead of accepting traffic
    /// with an accidentally empty view when Postgres is unavailable.
    pub async fn initialize(source: CursorDispatchSource) -> anyhow::Result<Arc<Self>> {
        let snapshot = source.load().await?;
        Ok(Arc::new(Self {
            source,
            snapshot: ArcSwap::from_pointee(snapshot),
            generation: AtomicU64::new(1),
            refresh_lock: tokio::sync::Mutex::new(()),
        }))
    }

    /// Refresh the full view and atomically publish it. A failed load never
    /// replaces the current last-good snapshot.
    pub async fn refresh_now(&self) -> anyhow::Result<CursorDispatchSnapshotStats> {
        // Admin mutations and the periodic task may overlap. Serialize full
        // rebuilds so an older background load cannot publish after the
        // post-mutation refresh and leave the data plane stale for 30 minutes.
        let _refresh_guard = self.refresh_lock.lock().await;
        let replacement = self.source.load().await?;
        self.snapshot.store(Arc::new(replacement));
        self.generation.fetch_add(1, Ordering::Relaxed);
        Ok(self.stats())
    }

    /// Publish a committed OAuth change. If its reload fails, erase that
    /// account's cached credential so subsequent requests cannot use the old
    /// login. The serialized normal refresh restores the account on recovery.
    pub async fn refresh_after_oauth_change(
        &self,
        account_name: &str,
    ) -> anyhow::Result<CursorDispatchSnapshotStats> {
        let _refresh_guard = self.refresh_lock.lock().await;
        match self.source.load().await {
            Ok(replacement) => {
                self.snapshot.store(Arc::new(replacement));
                self.generation.fetch_add(1, Ordering::Relaxed);
                Ok(self.stats())
            },
            Err(error) => {
                self.replace_account_auth_json(account_name, "{}");
                Err(error)
            },
        }
    }

    /// Authenticate against the local key snapshot.
    pub fn authenticate(
        &self,
        secret: &str,
        requirement: ProviderAccessRequirement,
    ) -> Result<AuthenticatedKey, ProviderAuthError> {
        let snapshot = self.snapshot.load();
        authenticate_snapshot(&snapshot, secret, requirement)
    }

    /// Resolve one already-authenticated key entirely from local memory.
    pub fn routes_for_key(&self, key_id: &str) -> Option<Arc<[ProviderCursorRoute]>> {
        self.snapshot
            .load()
            .by_key_id
            .get(key_id)
            .map(|entry| Arc::clone(&entry.routes))
    }

    /// Return the model catalog already loaded alongside the dispatch view.
    pub fn advertised_models(&self) -> Arc<[(String, String)]> {
        Arc::clone(&self.snapshot.load().models)
    }

    /// Snapshot account entitlements once when constructing a request pool.
    pub fn account_model_catalogs(&self) -> HashMap<String, Arc<[String]>> {
        self.snapshot.load().account_models.clone()
    }

    /// Apply one completed request's billable usage to the local key view.
    ///
    /// Durable accounting is written asynchronously to Postgres. Updating the
    /// immutable snapshot here keeps quota admission correct between the
    /// deliberately infrequent 30-minute control-plane refreshes.
    pub fn apply_key_billable_usage(&self, key_id: &str, billable_tokens: i64) {
        let billable_tokens = billable_tokens.max(0);
        if billable_tokens == 0 {
            return;
        }
        self.snapshot
            .rcu(|current| snapshot_with_usage_delta(current, key_id, billable_tokens));
    }

    /// Publish one rotated account credential into every local route
    /// atomically.
    pub fn replace_account_auth_json(&self, account_name: &str, auth_json: &str) {
        self.snapshot
            .rcu(|current| snapshot_with_account_auth_json(current, account_name, auth_json));
    }

    /// Return a credential-free diagnostic summary.
    pub fn stats(&self) -> CursorDispatchSnapshotStats {
        let snapshot = self.snapshot.load();
        CursorDispatchSnapshotStats {
            generation: self.generation.load(Ordering::Relaxed),
            key_count: snapshot.by_key_id.len(),
            route_count: snapshot
                .by_key_id
                .values()
                .map(|entry| entry.routes.len())
                .sum(),
            model_count: snapshot.models.len(),
            loaded_at_ms: snapshot.loaded_at_ms,
        }
    }
}

fn snapshot_with_usage_delta(
    current: &Arc<DispatchSnapshot>,
    key_id: &str,
    billable_tokens: i64,
) -> Arc<DispatchSnapshot> {
    let Some(current_entry) = current.by_key_id.get(key_id) else {
        return Arc::clone(current);
    };
    let mut replacement = (**current).clone();
    let mut next_entry = (**current_entry).clone();
    next_entry.key.billable_tokens_used = next_entry
        .key
        .billable_tokens_used
        .saturating_add(billable_tokens.max(0));
    let next_entry = Arc::new(next_entry);
    replacement
        .by_key_id
        .insert(key_id.to_string(), Arc::clone(&next_entry));
    for entry in replacement.by_hash.values_mut() {
        if entry.key.key_id == key_id {
            *entry = Arc::clone(&next_entry);
        }
    }
    Arc::new(replacement)
}

fn snapshot_with_account_auth_json(
    current: &Arc<DispatchSnapshot>,
    account_name: &str,
    auth_json: &str,
) -> Arc<DispatchSnapshot> {
    let mut replacement = (**current).clone();
    let mut by_key_id = HashMap::with_capacity(current.by_key_id.len());
    for (key_id, entry) in &current.by_key_id {
        if !entry
            .routes
            .iter()
            .any(|route| route.account_name == account_name)
        {
            by_key_id.insert(key_id.clone(), Arc::clone(entry));
            continue;
        }
        let mut next_entry = (**entry).clone();
        let mut routes = next_entry.routes.to_vec();
        for route in routes
            .iter_mut()
            .filter(|route| route.account_name == account_name)
        {
            route.auth_json = auth_json.to_string();
        }
        next_entry.routes = routes.into();
        by_key_id.insert(key_id.clone(), Arc::new(next_entry));
    }
    replacement.by_hash = current
        .by_hash
        .iter()
        .filter_map(|(key_hash, entry)| {
            by_key_id
                .get(&entry.key.key_id)
                .map(|replacement| (key_hash.clone(), Arc::clone(replacement)))
        })
        .collect();
    replacement.by_key_id = by_key_id;
    Arc::new(replacement)
}

fn authenticate_snapshot(
    snapshot: &DispatchSnapshot,
    secret: &str,
    requirement: ProviderAccessRequirement,
) -> Result<AuthenticatedKey, ProviderAuthError> {
    let hash = sha256_hex(secret.as_bytes());
    let entry = snapshot
        .by_hash
        .get(&hash)
        .ok_or(ProviderAuthError::InvalidSecret)?;
    validate_provider_key(&entry.key, requirement)?;
    Ok(entry.key.clone())
}

fn authenticated_key(key: AdminKey) -> AuthenticatedKey {
    let quota_billable_limit = i64::try_from(key.quota_billable_limit).unwrap_or(i64::MAX);
    // Cursor keys share the existing protocol-specific diagnostic switches.
    // Enabling either switch opts the standalone Cursor/Grok process into
    // full payload capture for both of its public protocols.
    let full_request_logging_enabled =
        key.codex_full_request_logging_enabled || key.kiro_full_request_logging_enabled;
    AuthenticatedKey {
        key_id: key.id,
        key_name: key.name,
        provider_type: key.provider_type,
        protocol_family: PROTOCOL_ANTHROPIC.to_string(),
        status: key.status,
        quota_billable_limit,
        billable_tokens_used: quota_billable_limit.saturating_sub(key.remaining_billable),
        moderation_fallback_enabled: false,
        codex_responses_lite_enabled: false,
        codex_full_request_logging_enabled: full_request_logging_enabled,
        codex_account_rpm_exempt: false,
        kiro_thinking_guard_enabled: false,
    }
}

fn sha256_hex(value: &[u8]) -> String {
    format!("{:x}", Sha256::digest(value))
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use llm_access_core::provider::{ProtocolFamily, ProviderType};

    use super::*;

    fn requirement() -> ProviderAccessRequirement {
        ProviderAccessRequirement {
            provider_type: Some(ProviderType::Cursor),
            protocol_family: Some(ProtocolFamily::Anthropic),
            allow_x_api_key: true,
        }
    }

    fn snapshot(secret: &str, status: &str, remaining: i64) -> DispatchSnapshot {
        let key = AuthenticatedKey {
            key_id: "key-1".into(),
            key_name: "Cursor key".into(),
            provider_type: PROVIDER_CURSOR.into(),
            protocol_family: PROTOCOL_ANTHROPIC.into(),
            status: status.into(),
            quota_billable_limit: 100,
            billable_tokens_used: 100_i64.saturating_sub(remaining),
            moderation_fallback_enabled: false,
            codex_responses_lite_enabled: false,
            codex_full_request_logging_enabled: false,
            codex_account_rpm_exempt: false,
            kiro_thinking_guard_enabled: false,
        };
        let entry = Arc::new(DispatchEntry {
            key,
            routes: Arc::from([]),
        });
        DispatchSnapshot {
            by_hash: HashMap::from([(sha256_hex(secret.as_bytes()), Arc::clone(&entry))]),
            by_key_id: HashMap::from([("key-1".into(), entry)]),
            models: Arc::from([]),
            account_models: HashMap::new(),
            loaded_at_ms: 1,
        }
    }

    #[test]
    fn local_snapshot_auth_applies_shared_status_and_quota_policy() {
        let active = snapshot("secret", "active", 20);
        assert_eq!(
            authenticate_snapshot(&active, "secret", requirement())
                .expect("active key")
                .key_id,
            "key-1"
        );
        assert!(matches!(
            authenticate_snapshot(&active, "wrong", requirement()),
            Err(ProviderAuthError::InvalidSecret)
        ));
        assert!(matches!(
            authenticate_snapshot(&snapshot("secret", "disabled", 20), "secret", requirement()),
            Err(ProviderAuthError::InactiveKey)
        ));
        assert!(matches!(
            authenticate_snapshot(&snapshot("secret", "active", 0), "secret", requirement()),
            Err(ProviderAuthError::QuotaExhausted { .. })
        ));
    }

    #[test]
    fn automatic_refresh_floor_is_thirty_minutes() {
        assert_eq!(MIN_REFRESH_INTERVAL, Duration::from_secs(30 * 60));
    }

    #[test]
    fn local_usage_delta_closes_quota_without_waiting_for_refresh() {
        let updated =
            snapshot_with_usage_delta(&Arc::new(snapshot("secret", "active", 20)), "key-1", 20);

        assert!(matches!(
            authenticate_snapshot(&updated, "secret", requirement()),
            Err(ProviderAuthError::QuotaExhausted { .. })
        ));
    }

    #[test]
    fn rotated_account_auth_updates_every_key_route() {
        let mut original = snapshot("secret", "active", 20);
        original
            .account_models
            .insert("grok-a".into(), vec!["grok-4.6".into()].into());
        let entry = original.by_key_id.get_mut("key-1").expect("entry");
        let mut replacement = (**entry).clone();
        replacement.routes = vec![ProviderCursorRoute {
            account_name: "grok-a".into(),
            upstream_provider: CursorUpstream::Grok,
            account_group_id_at_event: None,
            route_strategy_at_event: llm_access_core::provider::RouteStrategy::Auto,
            auth_json: r#"{"access":"old"}"#.into(),
            moderation_enabled: false,
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            account_request_max_concurrency: None,
            account_request_min_start_interval_ms: None,
            account_request_rpm_limit: 30,
            proxy: None,
        }]
        .into();
        let replacement = Arc::new(replacement);
        original
            .by_key_id
            .insert("key-1".into(), Arc::clone(&replacement));
        original.by_hash.insert(sha256_hex(b"secret"), replacement);

        let updated =
            snapshot_with_account_auth_json(&Arc::new(original), "grok-a", r#"{"access":"new"}"#);

        assert_eq!(updated.by_key_id["key-1"].routes[0].auth_json, r#"{"access":"new"}"#);
        assert_eq!(&*updated.account_models["grok-a"], &["grok-4.6".to_string()]);
        assert!(Arc::ptr_eq(&updated.by_key_id["key-1"], &updated.by_hash[&sha256_hex(b"secret")]));
    }
}
