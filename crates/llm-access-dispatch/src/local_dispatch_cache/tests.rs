use llm_access_core::store::{
    AdminKiroBalanceView, AdminKiroCacheView, AdminKiroStatusCacheUpdate, DispatchLayerSample,
    KEY_STATUS_ACTIVE, PROVIDER_KIRO,
};

use super::{
    replica::{
        merge_delta_tokens, merge_hydrate_full, merge_key_delete, DispatchReplica,
        KeyDispatchEntry, KiroRoutingEntry, TokenEntry, TokenPlane, Tombstone, TombstoneKey,
    },
    AccountAuthRow, DispatchCacheConfig, DispatchFillTrace, DispatchSource, LocalDispatchCache,
    TokenApply,
};

struct CountingSource {
    loads: std::sync::atomic::AtomicUsize,
    generation: std::sync::atomic::AtomicI64,
}

impl CountingSource {
    fn new(generation: i64) -> Self {
        Self {
            loads: std::sync::atomic::AtomicUsize::new(0),
            generation: std::sync::atomic::AtomicI64::new(generation),
        }
    }
}


impl DispatchSource for CountingSource {
    async fn load_replica(&self) -> anyhow::Result<DispatchReplica> {
        self.loads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut replica = DispatchReplica::default();
        replica.routing.hydrated_at_ms = super::unix_ms();
        Ok(replica)
    }

    async fn current_generation(&self) -> anyhow::Result<Option<i64>> {
        let generation = self.generation.load(std::sync::atomic::Ordering::SeqCst);
        Ok(Some(generation))
    }

    async fn load_account_auth(
        &self,
        _provider: &str,
        _account: &str,
    ) -> anyhow::Result<Option<AccountAuthRow>> {
        Ok(None)
    }

    async fn load_token_delta(&self, _since_ms: i64) -> anyhow::Result<TokenPlane> {
        Ok(TokenPlane::default())
    }

    async fn load_token_plane(&self) -> anyhow::Result<TokenPlane> {
        Ok(TokenPlane::default())
    }

    async fn mirror_replica(
        &self,
        _replica: &DispatchReplica,
        _generation: i64,
    ) -> anyhow::Result<()> {
        Ok(())
    }
}

fn kiro_account(name: &str, remaining: f64) -> KiroRoutingEntry {
    KiroRoutingEntry {
        account_name: name.to_string(),
        routing_identity: name.to_string(),
        cached_balance: Some(AdminKiroBalanceView {
            current_usage: 0.0,
            usage_limit: remaining.max(0.0),
            remaining,
            upstream_usage_limit: None,
            upstream_current_usage: None,
            local_credit_usage: None,
            local_credit_missing_events: None,
            local_credit_history_complete: None,
            manual_usage_limit: None,
            next_reset_at: None,
            subscription_title: None,
            user_id: None,
        }),
        cached_cache: Some(AdminKiroCacheView {
            status: "ready".to_string(),
            refresh_interval_seconds: 60,
            last_checked_at: None,
            last_success_at: None,
            error_message: None,
        }),
        ..KiroRoutingEntry::default()
    }
}

fn kiro_key(id: &str, hash: &str, names: Vec<&str>) -> KeyDispatchEntry {
    KeyDispatchEntry {
        key_id: id.to_string(),
        key_hash: hash.to_string(),
        key_name: id.to_string(),
        provider_type: PROVIDER_KIRO.to_string(),
        protocol_family: "anthropic".to_string(),
        status: KEY_STATUS_ACTIVE.to_string(),
        quota_billable_limit: 1_000_000,
        billable_tokens_used: 0,
        full_request_logging_enabled: false,
        kiro_thinking_guard_enabled: false,
        kiro_context_compaction_enabled: false,
        kiro_claude_auto_approve_enabled: false,
        kiro_image_pruning_enabled: false,
        kiro_low_load_routing_enabled: true,
        route_strategy: "auto".to_string(),
        account_group_id: None,
        selected_account_names: names.into_iter().map(str::to_string).collect(),
        uses_default_account_pool: true,
        key_updated_at_ms: 1,
        apply_seq: 0,
        policy: super::KeyRoutePolicy::default(),
    }
}

fn ready_cache_with_kiro(names: &[&str], remaining: f64) -> ArcCache {
    let mut replica = DispatchReplica::default();
    replica.routing.hydrated_at_ms = 1;
    for name in names {
        replica
            .routing
            .kiro_accounts
            .insert((*name).to_string(), kiro_account(name, remaining));
        replica
            .tokens
            .kiro_auth
            .insert((*name).to_string(), TokenEntry {
                auth_json: format!("token-{name}").into(),
                updated_at_ms: 1,
                apply_seq: 0,
            });
    }
    let key = kiro_key("key-1", "hash-1", names.to_vec());
    replica
        .routing
        .keys_by_hash
        .insert(key.key_hash.clone(), key.key_id.clone());
    replica.routing.keys_by_id.insert(key.key_id.clone(), key);
    LocalDispatchCache::from_ready_replica(replica)
}

type ArcCache = std::sync::Arc<LocalDispatchCache>;

fn hydrate_snapshot_keeping_keys(cache: &LocalDispatchCache) -> DispatchReplica {
    let current = cache.replica.load();
    DispatchReplica {
        routing: current.routing.clone(),
        tokens: TokenPlane::default(),
    }
}


impl LocalDispatchCache {
    fn rcu_for_test(&self, update: impl FnOnce(&mut DispatchReplica)) {
        self.rcu(update);
    }
}

mod actor;
mod coherence;
mod memory;
mod routing;
mod telemetry;
