use llm_access_core::store::{
    AdminKiroBalanceView, AdminKiroCacheView, AdminKiroStatusCacheUpdate, CodexPublicAccountStatus,
    CodexRateLimitBucket, CodexRateLimitStatus, CodexRateLimitWindow, DispatchLayerSample,
    KEY_STATUS_ACTIVE, PROVIDER_CODEX, PROVIDER_KIRO,
};

use super::{
    replica::{
        merge_delta_tokens, merge_hydrate_full, merge_key_delete, CodexRoutingEntry,
        DispatchReplica, KeyDispatchEntry, KiroRoutingEntry, TokenEntry, TokenPlane, Tombstone,
        TombstoneKey,
    },
    AccountAuthRow, DispatchCacheConfig, DispatchFillTrace, DispatchSource, LocalDispatchCache,
    PanicSource, TokenApply,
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

#[async_trait::async_trait]
impl DispatchSource for CountingSource {
    async fn load_replica(&self) -> anyhow::Result<DispatchReplica> {
        self.loads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut replica = DispatchReplica::default();
        replica.routing.hydrated_at_ms = super::unix_ms();
        Ok(replica)
    }

    async fn current_generations(&self) -> anyhow::Result<Option<(i64, i64)>> {
        let generation = self.generation.load(std::sync::atomic::Ordering::SeqCst);
        Ok(Some((generation, generation)))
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
        _generations: (i64, i64),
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
        codex_responses_lite_enabled: true,
        codex_full_request_logging_enabled: false,
        kiro_thinking_guard_enabled: false,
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

#[test]
fn request_path_does_not_call_panic_source() {
    let _source = PanicSource;
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    let key = cache.authenticate("hash-1").expect("key");
    let report = cache.resolve_kiro(&key);
    assert_eq!(report.routes.len(), 1);
    assert_eq!(report.timing.source, "local_memory");
    assert_eq!(report.timing.terminal_layer, "local_memory");
    assert!(!report.timing.route_fallback);
    assert_eq!(cache.stats().algorithm, "lru_tokens");
    cache
        .overlay_kiro_route(report.routes[0].clone())
        .expect("overlay");
}

#[tokio::test]
async fn actor_hydrates_immediately_and_notify_reloads_after_ready() {
    let cache = LocalDispatchCache::empty();
    let source = std::sync::Arc::new(CountingSource::new(1));
    cache.start(source.clone(), DispatchCacheConfig {
        routing_refresh: std::time::Duration::from_secs(3600),
        token_reconcile: std::time::Duration::from_secs(3600),
        token_full_scan: std::time::Duration::from_secs(3600),
        valkey_mirror: false,
    });
    wait_for_loads(&source, 1).await;
    assert!(cache.hydrated());

    source
        .generation
        .store(2, std::sync::atomic::Ordering::SeqCst);
    cache.notify_hydrate();
    wait_for_loads(&source, 2).await;
    assert_eq!(cache.last_generations(), (2, 2));

    // Notifications force a durable reload even when the generation did not
    // advance (for example, when a Valkey INCR failed).
    cache.notify_hydrate();
    wait_for_loads(&source, 3).await;
}

async fn wait_for_loads(source: &CountingSource, expected: usize) {
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while source.loads.load(std::sync::atomic::Ordering::SeqCst) < expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("dispatch actor load timeout");
}

#[test]
fn resolve_filters_exhausted_and_disabled() {
    let cache = ready_cache_with_kiro(&["ok", "empty", "dead"], 10.0);
    cache.rcu_for_test(|replica| {
        if let Some(account) = replica.routing.kiro_accounts.get_mut("empty") {
            if let Some(balance) = account.cached_balance.as_mut() {
                balance.remaining = 0.0;
            }
        }
        if let Some(account) = replica.routing.kiro_accounts.get_mut("dead") {
            account.disabled = true;
        }
    });
    let key = cache.authenticate("hash-1").expect("key");
    let names: Vec<_> = cache
        .resolve_kiro(&key)
        .routes
        .into_iter()
        .map(|route| route.account_name)
        .collect();
    assert_eq!(names, vec!["ok".to_string()]);
}

#[test]
fn two_hundred_eighty_three_name_filter() {
    let names: Vec<String> = (0..283).map(|i| format!("acc-{i}")).collect();
    let mut replica = DispatchReplica::default();
    replica.routing.hydrated_at_ms = 1;
    for (i, name) in names.iter().enumerate() {
        let remaining = if i < 229 { 5.0 } else { 0.0 };
        replica
            .routing
            .kiro_accounts
            .insert(name.clone(), kiro_account(name, remaining));
    }
    let mut key = kiro_key("key-1", "hash-1", names.iter().map(String::as_str).collect());
    key.selected_account_names = names;
    replica
        .routing
        .keys_by_hash
        .insert(key.key_hash.clone(), key.key_id.clone());
    replica.routing.keys_by_id.insert(key.key_id.clone(), key);
    let cache = LocalDispatchCache::from_ready_replica(replica);
    let key = cache.authenticate("hash-1").expect("key");
    let report = cache.resolve_kiro(&key);
    assert_eq!(report.timing.account_view_selected_count, 283);
    assert_eq!(report.timing.candidate_count, 229);
    assert!(report.timing.filter_build_ms < 5);
}

#[test]
fn token_push_wins_over_stale_hydrate() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    cache.apply_token_update(TokenApply {
        provider: PROVIDER_KIRO,
        account_name: "a".to_string(),
        auth_json: "t2".to_string(),
        updated_at_ms: 200,
        status: KEY_STATUS_ACTIVE.to_string(),
        last_error: None,
        last_refresh_at_ms: Some(200),
        profile_arn: None,
        user_id: None,
        account_id: None,
    });
    let mut incoming = hydrate_snapshot_keeping_keys(&cache);
    incoming
        .tokens
        .kiro_auth
        .insert("a".to_string(), TokenEntry {
            auth_json: "t1".into(),
            updated_at_ms: 100,
            apply_seq: 0,
        });
    cache.apply_hydrate_full(incoming, 150, 0);
    let key = cache.authenticate("hash-1").expect("key");
    let route = cache.resolve_kiro(&key).routes.pop().expect("route");
    let overlay = cache.overlay_kiro_route(route).expect("overlay");
    assert_eq!(overlay.auth_json, "t2");
}

#[test]
fn delete_is_not_resurrected_by_stale_hydrate() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    cache.apply_account_delete(PROVIDER_KIRO, "a", 50);
    let mut incoming = hydrate_snapshot_keeping_keys(&cache);
    incoming
        .routing
        .kiro_accounts
        .insert("a".to_string(), kiro_account("a", 10.0));
    cache.apply_hydrate_full(incoming, 40, 0);
    let key = cache.authenticate("hash-1").expect("key");
    assert!(cache.resolve_kiro(&key).routes.is_empty());
}

#[test]
fn recreate_after_delete_is_visible_before_hydrate() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    cache.apply_account_delete(PROVIDER_KIRO, "a", 50);
    let mut recreated = kiro_account("a", 8.0);
    recreated.account_updated_at_ms = 60;
    cache.apply_kiro_account_upsert(recreated, None);
    let key = cache.authenticate("hash-1").expect("key");
    assert_eq!(cache.resolve_kiro(&key).routes.len(), 1);
}

#[test]
fn delayed_delete_does_not_remove_a_newer_recreated_account() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    cache.apply_token_update(TokenApply {
        provider: PROVIDER_KIRO,
        account_name: "a".to_string(),
        auth_json: "recreated".to_string(),
        updated_at_ms: 100,
        status: KEY_STATUS_ACTIVE.to_string(),
        last_error: None,
        last_refresh_at_ms: Some(100),
        profile_arn: None,
        user_id: None,
        account_id: None,
    });

    cache.apply_account_delete(PROVIDER_KIRO, "a", 50);

    let key = cache.authenticate("hash-1").expect("key");
    let route = cache.resolve_kiro(&key).routes.pop().expect("route");
    assert_eq!(cache.overlay_kiro_route(route).expect("overlay").auth_json, "recreated");
}

#[test]
fn retained_tombstone_blocks_stale_valkey_slice_after_hydrate() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    cache.apply_key_delete("key-1", "hash-1", 50);
    let preserve_after_seq = cache.apply_watermark();
    let mut authoritative = DispatchReplica::default();
    authoritative.routing.hydrated_at_ms = 51;
    cache.apply_hydrate_full(authoritative, 51, preserve_after_seq);

    let mut stale_key = kiro_key("key-1", "hash-1", vec!["a"]);
    stale_key.key_updated_at_ms = 40;
    cache.apply_lazy_slice(stale_key, Vec::new(), Vec::new());

    assert!(cache.authenticate("hash-1").is_none());

    let mut recreated = kiro_key("key-1", "hash-1", vec!["a"]);
    recreated.key_updated_at_ms = 60;
    cache.apply_lazy_slice(recreated, Vec::new(), Vec::new());
    assert!(cache.authenticate("hash-1").is_some());
}

#[test]
fn authoritative_hydrate_accepts_same_millisecond_recreate() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    cache.apply_key_delete("key-1", "hash-1", 50);
    let preserve_after_seq = cache.apply_watermark();
    let mut authoritative = DispatchReplica::default();
    authoritative.routing.hydrated_at_ms = 51;
    let mut recreated = kiro_key("key-1", "hash-1", vec!["a"]);
    recreated.key_updated_at_ms = 50;
    authoritative
        .routing
        .keys_by_hash
        .insert(recreated.key_hash.clone(), recreated.key_id.clone());
    authoritative
        .routing
        .keys_by_id
        .insert(recreated.key_id.clone(), recreated);

    cache.apply_hydrate_full(authoritative, 51, preserve_after_seq);

    assert!(cache.authenticate("hash-1").is_some());
    let replica = cache.replica.load();
    assert!(!replica
        .routing
        .tombstones
        .contains_key(&TombstoneKey::KeyId("key-1".to_string())));
    assert!(!replica
        .routing
        .tombstones
        .contains_key(&TombstoneKey::KeyHash("hash-1".to_string())));
}

#[test]
fn deleting_old_key_does_not_remove_new_hash_owner() {
    let mut replica = DispatchReplica::default();
    let old = kiro_key("old", "shared", Vec::new());
    let new = kiro_key("new", "shared", Vec::new());
    replica
        .routing
        .keys_by_id
        .insert(old.key_id.clone(), old.clone());
    replica
        .routing
        .keys_by_id
        .insert(new.key_id.clone(), new.clone());
    replica
        .routing
        .keys_by_hash
        .insert("shared".to_string(), new.key_id.clone());

    merge_key_delete(&mut replica, &old.key_id, &old.key_hash, Tombstone {
        deleted_at_ms: 10,
        apply_seq: 1,
    });

    assert_eq!(replica.routing.keys_by_hash.get("shared"), Some(&new.key_id));
}

#[test]
fn merge_delta_does_not_drop_missing_accounts() {
    let mut current = DispatchReplica::default();
    current
        .tokens
        .kiro_auth
        .insert("a".to_string(), TokenEntry {
            auth_json: "a".into(),
            updated_at_ms: 1,
            apply_seq: 0,
        });
    current
        .tokens
        .kiro_auth
        .insert("b".to_string(), TokenEntry {
            auth_json: "b".into(),
            updated_at_ms: 1,
            apply_seq: 0,
        });
    let mut incoming = TokenPlane::default();
    incoming.kiro_auth.insert("a".to_string(), TokenEntry {
        auth_json: "a-prime".into(),
        updated_at_ms: 2,
        apply_seq: 0,
    });
    merge_delta_tokens(&mut current, incoming);
    assert_eq!(current.tokens.kiro_auth["a"].auth_json.as_ref(), "a-prime");
    assert_eq!(current.tokens.kiro_auth["b"].auth_json.as_ref(), "b");
}

#[test]
fn quota_exhausted_survives_newer_account_row() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    cache.apply_kiro_status(AdminKiroStatusCacheUpdate {
        account_name: "a".to_string(),
        balance: Some(AdminKiroBalanceView {
            current_usage: 10.0,
            usage_limit: 10.0,
            remaining: 0.0,
            upstream_usage_limit: None,
            manual_usage_limit: None,
            next_reset_at: None,
            subscription_title: None,
            user_id: None,
        }),
        cache: AdminKiroCacheView {
            status: "quota_exhausted".to_string(),
            refresh_interval_seconds: 60,
            last_checked_at: Some(5),
            last_success_at: None,
            error_message: None,
        },
        refreshed_at_ms: 5,
        expires_at_ms: 0,
        last_error: None,
    });
    let mut incoming = hydrate_snapshot_keeping_keys(&cache);
    let mut account = kiro_account("a", 10.0);
    account.account_updated_at_ms = 20;
    account.cached_cache = Some(AdminKiroCacheView {
        status: "ready".to_string(),
        refresh_interval_seconds: 60,
        last_checked_at: None,
        last_success_at: None,
        error_message: None,
    });
    account.status_refreshed_at_ms = 1;
    incoming
        .routing
        .kiro_accounts
        .insert("a".to_string(), account);
    cache.apply_hydrate_full(incoming, 15, 0);
    let key = cache.authenticate("hash-1").expect("key");
    assert!(cache.resolve_kiro(&key).routes.is_empty());
}

#[test]
fn billable_tokens_do_not_rewind_on_newer_key_row() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    cache.apply_billable_delta("key-1", 20);
    let mut incoming = DispatchReplica::default();
    let mut key = kiro_key("key-1", "hash-1", vec!["a"]);
    key.key_updated_at_ms = 50;
    key.billable_tokens_used = 12;
    incoming.routing.keys_by_id.insert(key.key_id.clone(), key);
    cache.apply_hydrate_full(incoming, 40, 0);
    let authenticated = cache.authenticate("hash-1").expect("key");
    assert_eq!(authenticated.billable_tokens_used, 20);
}

#[test]
fn empty_token_plane_does_not_wipe_ready_tokens() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    cache.apply_token_update(TokenApply {
        provider: PROVIDER_KIRO,
        account_name: "a".to_string(),
        auth_json: "keep".to_string(),
        updated_at_ms: 9,
        status: KEY_STATUS_ACTIVE.to_string(),
        last_error: None,
        last_refresh_at_ms: None,
        profile_arn: None,
        user_id: None,
        account_id: None,
    });
    cache.apply_hydrate_full(hydrate_snapshot_keeping_keys(&cache), 10, 0);
    let key = cache.authenticate("hash-1").expect("key");
    let route = cache.resolve_kiro(&key).routes.pop().expect("route");
    assert_eq!(cache.overlay_kiro_route(route).expect("overlay").auth_json, "keep");
}

#[test]
fn terminal_codex_error_skips_account() {
    let mut replica = DispatchReplica::default();
    replica.routing.hydrated_at_ms = 1;
    replica
        .routing
        .codex_accounts
        .insert("bad".to_string(), CodexRoutingEntry {
            account_name: "bad".to_string(),
            last_error: Some("refresh_token_reused".to_string()),
            ..CodexRoutingEntry::default()
        });
    let key = KeyDispatchEntry {
        key_id: "ck".to_string(),
        key_hash: "ch".to_string(),
        key_name: "ck".to_string(),
        provider_type: PROVIDER_CODEX.to_string(),
        protocol_family: "openai".to_string(),
        status: KEY_STATUS_ACTIVE.to_string(),
        quota_billable_limit: 1,
        billable_tokens_used: 0,
        codex_responses_lite_enabled: true,
        codex_full_request_logging_enabled: false,
        kiro_thinking_guard_enabled: false,
        route_strategy: "auto".to_string(),
        account_group_id: None,
        selected_account_names: vec!["bad".to_string()],
        uses_default_account_pool: false,
        key_updated_at_ms: 1,
        apply_seq: 0,
        policy: super::KeyRoutePolicy::default(),
    };
    replica
        .routing
        .keys_by_hash
        .insert(key.key_hash.clone(), key.key_id.clone());
    replica.routing.keys_by_id.insert(key.key_id.clone(), key);
    let cache = LocalDispatchCache::from_ready_replica(replica);
    let key = cache.authenticate("ch").expect("key");
    assert!(cache.resolve_codex(&key, None).routes.is_empty());
}

impl LocalDispatchCache {
    fn rcu_for_test(&self, update: impl FnOnce(&mut DispatchReplica)) {
        self.rcu(update);
    }
}

#[test]
fn apply_key_upsert_is_visible_before_hydrate() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    let mut key = kiro_key("key-2", "hash-2", vec!["a"]);
    key.uses_default_account_pool = true;
    cache.apply_key_upsert(key);
    let created = cache.authenticate("hash-2").expect("created key");
    assert_eq!(created.key_id, "key-2");
}

#[test]
fn group_upsert_fans_out_selected_names() {
    let cache = ready_cache_with_kiro(&["a", "b"], 10.0);
    cache.apply_group_upsert("g1".to_string(), vec!["b".to_string()], 10);
    cache.rcu_for_test(|replica| {
        if let Some(key) = replica.routing.keys_by_id.get_mut("key-1") {
            key.account_group_id = Some("g1".to_string());
            key.uses_default_account_pool = false;
            key.policy
                .model_group_preference_group_ids
                .insert("model-a".to_string(), "g1".to_string());
        }
    });
    cache.apply_group_upsert("g1".to_string(), vec!["a".to_string()], 11);
    let key = cache.authenticate("hash-1").expect("key");
    let names: Vec<_> = cache
        .resolve_kiro(&key)
        .routes
        .into_iter()
        .map(|route| route.account_name)
        .collect();
    assert_eq!(names, vec!["a".to_string()]);
    assert_eq!(
        cache.replica.load().routing.keys_by_id["key-1"]
            .policy
            .model_group_preferred_account_names["model-a"],
        vec!["a".to_string()]
    );
}

#[test]
fn hydrate_full_drops_pg_deleted_row_without_local_apply_seq() {
    let mut current = DispatchReplica::default();
    current
        .routing
        .kiro_accounts
        .insert("gone".to_string(), kiro_account("gone", 1.0));
    current
        .routing
        .kiro_accounts
        .insert("kept".to_string(), kiro_account("kept", 1.0));
    let mut incoming = DispatchReplica::default();
    incoming
        .routing
        .kiro_accounts
        .insert("kept".to_string(), kiro_account("kept", 1.0));
    merge_hydrate_full(&mut current, incoming, 10, 0);
    assert!(!current.routing.kiro_accounts.contains_key("gone"));
    assert!(current.routing.kiro_accounts.contains_key("kept"));
}

#[test]
fn hydrate_only_preserves_mutations_newer_than_its_watermark() {
    let mut current = DispatchReplica::default();
    let mut old = kiro_account("old", 1.0);
    old.account_apply_seq = 7;
    let mut concurrent = kiro_account("concurrent", 1.0);
    concurrent.account_apply_seq = 8;
    current.routing.kiro_accounts.insert("old".to_string(), old);
    current
        .routing
        .kiro_accounts
        .insert("concurrent".to_string(), concurrent);

    merge_hydrate_full(&mut current, DispatchReplica::default(), 10, 7);

    assert!(!current.routing.kiro_accounts.contains_key("old"));
    assert!(current.routing.kiro_accounts.contains_key("concurrent"));
}

#[test]
fn hydrate_preserves_concurrent_codex_status_but_clears_old_status() {
    let cache = LocalDispatchCache::empty();
    let before_status = cache.apply_watermark();
    cache.apply_codex_rate_limit_status(CodexRateLimitStatus::loading(60));

    cache.apply_hydrate_full(DispatchReplica::default(), 10, before_status);
    assert!(cache.replica.load().routing.codex_rate_limit.is_some());

    let after_status = cache.apply_watermark();
    cache.apply_hydrate_full(DispatchReplica::default(), 11, after_status);
    assert!(cache.replica.load().routing.codex_rate_limit.is_none());
}

#[test]
fn hydrate_preserves_same_millisecond_runtime_write_after_watermark() {
    let cache = LocalDispatchCache::empty();
    let preserve_after_seq = cache.apply_watermark();
    let updated_at_ms = cache
        .replica
        .load()
        .routing
        .runtime
        .updated_at_ms
        .saturating_add(1);
    let fresh = crate::records::RuntimeConfigRecord {
        updated_at_ms,
        kiro_upstream_headers_timeout_ms: 12_345,
        ..crate::records::RuntimeConfigRecord::default()
    };
    cache.apply_runtime_config(fresh);

    let mut stale = DispatchReplica::default();
    stale.routing.hydrated_at_ms = 43;
    stale.routing.runtime.updated_at_ms = updated_at_ms;
    stale.routing.runtime.kiro_upstream_headers_timeout_ms = 99;
    cache.apply_hydrate_full(stale, 43, preserve_after_seq);

    assert_eq!(
        cache
            .replica
            .load()
            .routing
            .runtime
            .kiro_upstream_headers_timeout_ms,
        12_345
    );
}

#[test]
fn hydrate_same_millisecond_payload_replaces_pre_watermark_local_state() {
    let cache = ready_cache_with_kiro(&["a", "b"], 10.0);
    let updated_at_ms = cache
        .replica
        .load()
        .routing
        .runtime
        .updated_at_ms
        .saturating_add(1);
    cache.apply_runtime_config(crate::records::RuntimeConfigRecord {
        updated_at_ms,
        kiro_upstream_headers_timeout_ms: 111,
        ..crate::records::RuntimeConfigRecord::default()
    });
    cache.apply_group_upsert("g1".to_string(), vec!["a".to_string()], updated_at_ms);
    let preserve_after_seq = cache.apply_watermark();

    let mut authoritative = hydrate_snapshot_keeping_keys(&cache);
    authoritative.routing.hydrated_at_ms = updated_at_ms;
    authoritative.routing.runtime.updated_at_ms = updated_at_ms;
    authoritative
        .routing
        .runtime
        .kiro_upstream_headers_timeout_ms = 222;
    let group = authoritative
        .routing
        .groups_by_id
        .get_mut("g1")
        .expect("group");
    group.account_names = vec!["b".to_string()];
    group.apply_seq = 0;

    cache.apply_hydrate_full(authoritative, updated_at_ms, preserve_after_seq);

    let replica = cache.replica.load();
    assert_eq!(replica.routing.runtime.kiro_upstream_headers_timeout_ms, 222);
    assert_eq!(replica.routing.groups_by_id["g1"].account_names, vec!["b".to_string()]);
}

#[test]
fn first_hydrate_replaces_synthetic_runtime_default() {
    let cache = LocalDispatchCache::empty();
    let mut incoming = DispatchReplica::default();
    incoming.routing.hydrated_at_ms = 2;
    incoming.routing.runtime.updated_at_ms = 1;
    incoming.routing.runtime.kiro_upstream_headers_timeout_ms = 12_345;
    incoming.routing.runtime.dispatch_cache_max_bytes = 16 * 1024 * 1024;

    cache.apply_hydrate_full(incoming, 1, cache.apply_watermark());

    assert_eq!(
        cache
            .replica
            .load()
            .routing
            .runtime
            .kiro_upstream_headers_timeout_ms,
        12_345
    );
    assert_eq!(cache.stats().max_bytes, 16 * 1024 * 1024);
}

#[test]
fn runtime_update_refreshes_global_policy_but_preserves_key_override() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    let first_updated_at_ms = cache
        .replica
        .load()
        .routing
        .runtime
        .updated_at_ms
        .saturating_add(1);
    let first = crate::records::RuntimeConfigRecord {
        updated_at_ms: first_updated_at_ms,
        kiro_billable_model_multipliers_json: r#"{"global":2}"#.to_string(),
        ..crate::records::RuntimeConfigRecord::default()
    };
    cache.apply_runtime_config(first);
    assert_eq!(
        cache.replica.load().routing.keys_by_id["key-1"]
            .policy
            .billable_model_multipliers_json,
        r#"{"global":2}"#
    );

    cache.rcu_for_test(|replica| {
        let policy = &mut replica
            .routing
            .keys_by_id
            .get_mut("key-1")
            .expect("key")
            .policy;
        policy.billable_model_multipliers_override_json = Some(r#"{"key":3}"#.to_string());
    });
    let second = crate::records::RuntimeConfigRecord {
        updated_at_ms: first_updated_at_ms.saturating_add(1),
        kiro_billable_model_multipliers_json: r#"{"global":4}"#.to_string(),
        ..crate::records::RuntimeConfigRecord::default()
    };
    cache.apply_runtime_config(second);
    assert_eq!(
        cache.replica.load().routing.keys_by_id["key-1"]
            .policy
            .billable_model_multipliers_json,
        r#"{"key":3}"#
    );
}

#[test]
fn missing_route_token_write_requests_authoritative_hydrate() {
    let cache = LocalDispatchCache::empty();
    cache.apply_token_update(TokenApply {
        provider: PROVIDER_KIRO,
        account_name: "recreated".to_string(),
        auth_json: "token".to_string(),
        updated_at_ms: 42,
        status: KEY_STATUS_ACTIVE.to_string(),
        last_error: None,
        last_refresh_at_ms: Some(42),
        profile_arn: None,
        user_id: None,
        account_id: None,
    });

    assert!(cache
        .needs_hydrate
        .load(std::sync::atomic::Ordering::Acquire));
}

#[test]
fn same_millisecond_token_replay_replaces_stale_payload() {
    let mut current = DispatchReplica::default();
    current
        .tokens
        .kiro_auth
        .insert("a".to_string(), TokenEntry {
            auth_json: "stale".into(),
            updated_at_ms: 42,
            apply_seq: 0,
        });
    let mut delta = TokenPlane::default();
    delta.kiro_auth.insert("a".to_string(), TokenEntry {
        auth_json: "fresh".into(),
        updated_at_ms: 42,
        apply_seq: 0,
    });

    merge_delta_tokens(&mut current, delta);

    assert_eq!(current.tokens.kiro_auth["a"].auth_json.as_ref(), "fresh");
}

#[test]
fn concurrent_replica_writes_do_not_lose_entries() {
    let cache = LocalDispatchCache::empty();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(16));
    let threads = (0..16)
        .map(|index| {
            let cache = std::sync::Arc::clone(&cache);
            let barrier = std::sync::Arc::clone(&barrier);
            std::thread::spawn(move || {
                let id = format!("key-{index}");
                barrier.wait();
                cache.apply_key_upsert(kiro_key(&id, &format!("hash-{index}"), Vec::new()));
            })
        })
        .collect::<Vec<_>>();
    for thread in threads {
        thread.join().expect("replica writer");
    }

    assert_eq!(cache.stats().keys, 16);
}

#[test]
fn lowering_cap_evicts_cold_tokens() {
    let cache = ready_cache_with_kiro(&["hot", "cold"], 10.0);
    cache.apply_token_update(TokenApply {
        provider: PROVIDER_KIRO,
        account_name: "hot".to_string(),
        auth_json: "h".repeat(5 * 1024 * 1024),
        updated_at_ms: 2,
        status: KEY_STATUS_ACTIVE.to_string(),
        last_error: None,
        last_refresh_at_ms: None,
        profile_arn: None,
        user_id: None,
        account_id: None,
    });
    cache.apply_token_update(TokenApply {
        provider: PROVIDER_KIRO,
        account_name: "cold".to_string(),
        auth_json: "c".repeat(5 * 1024 * 1024),
        updated_at_ms: 2,
        status: KEY_STATUS_ACTIVE.to_string(),
        last_error: None,
        last_refresh_at_ms: None,
        profile_arn: None,
        user_id: None,
        account_id: None,
    });
    cache.touch_tokens(PROVIDER_KIRO, &["hot".to_string()]);
    let token_epoch_before = cache.stats().token_epoch;
    cache.set_max_bytes(8 * 1024 * 1024);
    let stats = cache.stats();
    assert_eq!(stats.algorithm, "lru_tokens");
    assert!(stats.estimated_bytes <= stats.max_bytes);
    assert!(stats.token_epoch > token_epoch_before);
    let key = cache.authenticate("hash-1").expect("key");
    assert_eq!(cache.resolve_kiro(&key).routes.len(), 2);
    let cold = cache
        .resolve_kiro(&key)
        .routes
        .into_iter()
        .find(|route| route.account_name == "cold")
        .expect("cold routing metadata stays pinned");
    assert!(cache.overlay_kiro_route(cold).is_none());
    let algorithm = cache.algorithm_snapshot();
    assert_eq!(algorithm.pinned, "routing_metadata");
    assert!(algorithm.evicts.contains(&"kiro_token"));
}

#[test]
fn point_refill_is_promoted_before_eviction() {
    let cache = ready_cache_with_kiro(&["old", "refill"], 10.0);
    cache.apply_token_update(TokenApply {
        provider: PROVIDER_KIRO,
        account_name: "old".to_string(),
        auth_json: "o".repeat(5 * 1024 * 1024),
        updated_at_ms: 2,
        status: KEY_STATUS_ACTIVE.to_string(),
        last_error: None,
        last_refresh_at_ms: None,
        profile_arn: None,
        user_id: None,
        account_id: None,
    });
    cache.touch_tokens(PROVIDER_KIRO, &["old".to_string()]);
    cache.set_max_bytes(8 * 1024 * 1024);

    let mut entry = kiro_account("refill", 10.0);
    entry.account_updated_at_ms = 3;
    cache.apply_kiro_account_upsert(
        entry,
        Some(TokenEntry {
            auth_json: "r".repeat(5 * 1024 * 1024).into(),
            updated_at_ms: 3,
            apply_seq: 0,
        }),
    );

    let key = cache.authenticate("hash-1").expect("key");
    let route = cache
        .resolve_kiro(&key)
        .routes
        .into_iter()
        .find(|route| route.account_name == "refill")
        .expect("refill route");
    assert!(cache.overlay_kiro_route(route).is_some());
}

#[test]
fn full_token_scan_deletion_advances_epoch() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    let epoch_before = cache.stats().token_epoch;
    let preserve_after_seq = cache.apply_watermark();

    cache.apply_token_full_scan(TokenPlane::default(), preserve_after_seq);

    let stats = cache.stats();
    assert_eq!(stats.tokens, 0);
    assert!(stats.token_epoch > epoch_before);
}

#[test]
fn default_pool_expansion_is_deterministic() {
    let mut replica = DispatchReplica::default();
    for name in ["z", "a", "m"] {
        replica
            .routing
            .kiro_accounts
            .insert(name.to_string(), kiro_account(name, 1.0));
    }
    let cache = LocalDispatchCache::from_ready_replica(replica);

    assert_eq!(
        cache.expand_selected_account_names_for(PROVIDER_KIRO, "auto", None, None, &[]),
        vec!["a".to_string(), "m".to_string(), "z".to_string()]
    );
}

#[test]
fn resolve_consumes_fill_trace_once() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    cache.record_fill_trace("key-1", DispatchFillTrace {
        layers: vec![
            DispatchLayerSample {
                layer: "local_memory".to_string(),
                hit: false,
                ms: 0,
                ..DispatchLayerSample::default()
            },
            DispatchLayerSample {
                layer: "valkey".to_string(),
                hit: true,
                ms: 4,
                keys_tried: Some(1),
                keys_hit: Some(1),
                rows: None,
            },
        ],
        terminal_layer: "valkey".to_string(),
    });
    let key = cache.authenticate("hash-1").expect("key");
    let report = cache.resolve_kiro(&key);
    assert_eq!(report.timing.terminal_layer, "valkey");
    assert_eq!(report.timing.source, "valkey");
    assert_eq!(report.timing.layers.len(), 2);
    assert_eq!(cache.stats().last_fill_layer.as_deref(), Some("valkey"));
    let again = cache.resolve_kiro(&key);
    assert_eq!(again.timing.terminal_layer, "local_memory");
    assert_eq!(again.timing.layers.len(), 1);
}

#[test]
fn fill_traces_for_the_same_key_are_queued() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    for layer in ["first", "second"] {
        cache.record_fill_trace("key-1", DispatchFillTrace {
            layers: Vec::new(),
            terminal_layer: layer.to_string(),
        });
    }

    assert_eq!(
        cache
            .take_fill_trace("key-1")
            .expect("first fill trace should remain queued")
            .terminal_layer,
        "first"
    );
    assert_eq!(
        cache
            .take_fill_trace("key-1")
            .expect("second fill trace should remain queued")
            .terminal_layer,
        "second"
    );
    assert!(cache.take_fill_trace("key-1").is_none());
}

#[test]
fn codex_limit_id_changes_local_candidate_order() {
    let mut replica = DispatchReplica::default();
    for name in ["generic", "special"] {
        replica
            .routing
            .codex_accounts
            .insert(name.to_string(), CodexRoutingEntry {
                account_name: name.to_string(),
                ..CodexRoutingEntry::default()
            });
        replica
            .tokens
            .codex_auth
            .insert(name.to_string(), TokenEntry {
                auth_json: "{}".into(),
                updated_at_ms: 1,
                apply_seq: 0,
            });
    }
    let key = KeyDispatchEntry {
        key_id: "codex-key".to_string(),
        key_hash: "codex-hash".to_string(),
        key_name: "codex-key".to_string(),
        provider_type: PROVIDER_CODEX.to_string(),
        protocol_family: "openai".to_string(),
        status: KEY_STATUS_ACTIVE.to_string(),
        quota_billable_limit: 1,
        billable_tokens_used: 0,
        codex_responses_lite_enabled: true,
        codex_full_request_logging_enabled: false,
        kiro_thinking_guard_enabled: false,
        route_strategy: "auto".to_string(),
        account_group_id: None,
        selected_account_names: vec!["generic".to_string(), "special".to_string()],
        uses_default_account_pool: false,
        key_updated_at_ms: 1,
        apply_seq: 0,
        policy: super::KeyRoutePolicy::default(),
    };
    replica
        .routing
        .keys_by_hash
        .insert(key.key_hash.clone(), key.key_id.clone());
    replica.routing.keys_by_id.insert(key.key_id.clone(), key);
    replica.routing.codex_rate_limit = Some(CodexRateLimitStatus {
        status: KEY_STATUS_ACTIVE.to_string(),
        refresh_interval_seconds: 300,
        last_checked_at: Some(1),
        last_success_at: Some(1),
        source_url: String::new(),
        error_message: None,
        accounts: vec![
            codex_account_status("generic", 90.0),
            codex_account_status("special", 10.0),
        ],
        buckets: vec![codex_bucket("generic", 0.0), codex_bucket("special", 50.0)],
    });
    let cache = LocalDispatchCache::from_ready_replica(replica);
    let key = cache.authenticate("codex-hash").expect("key");

    assert_eq!(cache.resolve_codex(&key, None).routes[0].account_name, "generic");
    assert_eq!(cache.resolve_codex(&key, Some("model-special")).routes[0].account_name, "special");
}

fn codex_account_status(name: &str, remaining: f64) -> CodexPublicAccountStatus {
    CodexPublicAccountStatus {
        name: name.to_string(),
        status: KEY_STATUS_ACTIVE.to_string(),
        plan_type: Some("plus".to_string()),
        primary_remaining_percent: Some(remaining),
        secondary_remaining_percent: None,
        rate_limit_reset_credits_available: None,
        last_usage_checked_at: Some(1),
        last_usage_success_at: Some(1),
        usage_error_message: None,
    }
}

fn codex_bucket(account_name: &str, remaining: f64) -> CodexRateLimitBucket {
    CodexRateLimitBucket {
        limit_id: "model-special".to_string(),
        limit_name: None,
        display_name: "model-special".to_string(),
        is_primary: false,
        plan_type: Some("plus".to_string()),
        primary: Some(CodexRateLimitWindow {
            used_percent: 100.0 - remaining,
            remaining_percent: remaining,
            window_duration_mins: Some(300),
            resets_at: Some(2),
        }),
        secondary: None,
        credits: None,
        account_name: Some(account_name.to_string()),
    }
}

#[test]
fn apply_lazy_slice_is_visible_to_authenticate() {
    let cache = LocalDispatchCache::empty();
    let mut key = kiro_key("key-lazy", "hash-lazy", vec!["acc"]);
    key.uses_default_account_pool = false;
    cache.apply_lazy_slice(
        key,
        vec![(
            kiro_account("acc", 8.0),
            Some(TokenEntry {
                auth_json: "{}".into(),
                updated_at_ms: 1,
                apply_seq: 0,
            }),
        )],
        Vec::new(),
    );
    let authenticated = cache.authenticate("hash-lazy").expect("lazy key");
    let report = cache.resolve_kiro(&authenticated);
    assert_eq!(report.routes.len(), 1);
    assert_eq!(report.routes[0].account_name, "acc");
}

#[test]
fn stale_lazy_slice_does_not_overwrite_newer_write_through() {
    let cache = ready_cache_with_kiro(&["acc"], 8.0);
    cache.apply_token_update(TokenApply {
        provider: PROVIDER_KIRO,
        account_name: "acc".to_string(),
        auth_json: "fresh".to_string(),
        updated_at_ms: 100,
        status: KEY_STATUS_ACTIVE.to_string(),
        last_error: None,
        last_refresh_at_ms: Some(100),
        profile_arn: None,
        user_id: None,
        account_id: None,
    });
    let mut stale_account = kiro_account("acc", 8.0);
    stale_account.status = "disabled".to_string();
    stale_account.account_updated_at_ms = 50;
    cache.apply_lazy_slice(
        kiro_key("key-1", "hash-1", vec!["acc"]),
        vec![(
            stale_account,
            Some(TokenEntry {
                auth_json: "stale".into(),
                updated_at_ms: 50,
                apply_seq: 0,
            }),
        )],
        Vec::new(),
    );

    let key = cache.authenticate("hash-1").expect("key");
    let route = cache.resolve_kiro(&key).routes.pop().expect("active route");
    assert_eq!(cache.overlay_kiro_route(route).expect("overlay").auth_json, "fresh");
}

#[test]
fn skip_catchup_when_generation_unchanged() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    cache.set_last_generations(3, 4);
    assert!(cache.should_skip_catchup((3, 4)));
    assert!(!cache.should_skip_catchup((4, 4)));
    let cold = LocalDispatchCache::empty();
    cold.set_last_generations(1, 1);
    assert!(!cold.should_skip_catchup((1, 1)));
}

#[test]
fn job_samples_record_ok_and_error() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    cache.note_job_ok("hydrate", 12);
    cache.note_job_err("token_reconcile", 3, "pg timeout".to_string());
    let jobs = cache.job_samples();
    let hydrate = jobs
        .iter()
        .find(|job| job.name == "hydrate")
        .expect("hydrate");
    let reconcile = jobs
        .iter()
        .find(|job| job.name == "token_reconcile")
        .expect("reconcile");
    assert_eq!(hydrate.ok, 1);
    assert_eq!(hydrate.last_ms, 12);
    assert_eq!(reconcile.errors, 1);
    assert_eq!(reconcile.last_error.as_deref(), Some("pg timeout"));
}

#[test]
fn dispatch_cache_config_defaults_are_slow() {
    let config = DispatchCacheConfig::default();
    assert_eq!(config.routing_refresh, std::time::Duration::from_secs(2 * 60));
    assert_eq!(config.token_reconcile, std::time::Duration::from_secs(15));
    assert_eq!(config.token_full_scan, std::time::Duration::from_secs(15 * 60));
}

#[test]
fn hydrate_error_summary_preserves_utf8_boundaries() {
    let error = anyhow::anyhow!(format!("{}错误", "x".repeat(199)));
    let summary = super::actor::summarize_hydrate_error(&error);

    assert_eq!(summary, format!("{}…", "x".repeat(199)));
}

#[test]
fn token_clocks_advance_last_seen_and_do_not_go_backwards() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    cache.apply_token_update(TokenApply {
        provider: PROVIDER_KIRO,
        account_name: "a".to_string(),
        auth_json: "t2".to_string(),
        updated_at_ms: 200,
        status: KEY_STATUS_ACTIVE.to_string(),
        last_error: None,
        last_refresh_at_ms: Some(200),
        profile_arn: None,
        user_id: None,
        account_id: None,
    });
    assert_eq!(cache.last_token_seen_ms(), 200);
    let mut incoming = hydrate_snapshot_keeping_keys(&cache);
    incoming
        .tokens
        .kiro_auth
        .insert("a".to_string(), TokenEntry {
            auth_json: "t1".into(),
            updated_at_ms: 100,
            apply_seq: 0,
        });
    cache.apply_hydrate_full(incoming, 150, 0);
    assert_eq!(cache.last_token_seen_ms(), 200);
}
