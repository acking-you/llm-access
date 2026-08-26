use llm_access_core::store::{
    AdminKiroBalanceView, AdminKiroCacheView, AdminKiroStatusCacheUpdate, DispatchLayerSample,
    KEY_STATUS_ACTIVE, PROVIDER_CODEX, PROVIDER_KIRO,
};

use super::{
    replica::{
        merge_delta_tokens, merge_hydrate_full, CodexRoutingEntry, DispatchReplica,
        KeyDispatchEntry, KiroRoutingEntry, TokenEntry, TokenPlane,
    },
    DispatchCacheConfig, DispatchFillTrace, LocalDispatchCache, PanicSource, TokenApply,
};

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
    assert_eq!(cache.stats().algorithm, "lru_tokens_and_views");
    cache
        .overlay_kiro_route(report.routes[0].clone())
        .expect("overlay");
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
            auth_json: "t1".to_string(),
            updated_at_ms: 100,
            apply_seq: 0,
            last_access_ms: 0,
        });
    cache.apply_hydrate_full(incoming, 150);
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
    cache.apply_hydrate_full(incoming, 40);
    let key = cache.authenticate("hash-1").expect("key");
    assert!(cache.resolve_kiro(&key).routes.is_empty());
}

#[test]
fn recreate_after_delete_is_visible_before_hydrate() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    cache.apply_account_delete(PROVIDER_KIRO, "a", 50);
    cache.apply_kiro_account_upsert(kiro_account("a", 8.0), None);
    let key = cache.authenticate("hash-1").expect("key");
    assert_eq!(cache.resolve_kiro(&key).routes.len(), 1);
}

#[test]
fn merge_delta_does_not_drop_missing_accounts() {
    let mut current = DispatchReplica::default();
    current
        .tokens
        .kiro_auth
        .insert("a".to_string(), TokenEntry {
            auth_json: "a".to_string(),
            updated_at_ms: 1,
            apply_seq: 0,
            last_access_ms: 0,
        });
    current
        .tokens
        .kiro_auth
        .insert("b".to_string(), TokenEntry {
            auth_json: "b".to_string(),
            updated_at_ms: 1,
            apply_seq: 0,
            last_access_ms: 0,
        });
    let mut incoming = TokenPlane::default();
    incoming.kiro_auth.insert("a".to_string(), TokenEntry {
        auth_json: "a-prime".to_string(),
        updated_at_ms: 2,
        apply_seq: 0,
        last_access_ms: 0,
    });
    merge_delta_tokens(&mut current, incoming);
    assert_eq!(current.tokens.kiro_auth["a"].auth_json, "a-prime");
    assert_eq!(current.tokens.kiro_auth["b"].auth_json, "b");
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
    cache.apply_hydrate_full(incoming, 15);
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
    cache.apply_hydrate_full(incoming, 40);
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
    cache.apply_hydrate_full(hydrate_snapshot_keeping_keys(&cache), 10);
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
    assert!(cache.resolve_codex(&key).routes.is_empty());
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
    merge_hydrate_full(&mut current, incoming, 10);
    assert!(!current.routing.kiro_accounts.contains_key("gone"));
    assert!(current.routing.kiro_accounts.contains_key("kept"));
}

#[test]
fn lowering_cap_evicts_cold_tokens() {
    let cache = ready_cache_with_kiro(&["hot", "cold"], 10.0);
    cache.apply_token_update(TokenApply {
        provider: PROVIDER_KIRO,
        account_name: "hot".to_string(),
        auth_json: "h".repeat(4096),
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
        auth_json: "c".repeat(4096),
        updated_at_ms: 2,
        status: KEY_STATUS_ACTIVE.to_string(),
        last_error: None,
        last_refresh_at_ms: None,
        profile_arn: None,
        user_id: None,
        account_id: None,
    });
    let _ = cache.authenticate("hash-1");
    cache.resolve_kiro(&cache.authenticate("hash-1").expect("key"));
    cache.set_max_bytes(8 * 1024 * 1024);
    let stats = cache.stats();
    assert_eq!(stats.algorithm, "lru_tokens_and_views");
    assert!(stats.estimated_bytes <= stats.max_bytes);
    let algorithm = cache.algorithm_snapshot();
    assert_eq!(algorithm.pinned, "key_hashes");
    assert!(algorithm.evicts.contains(&"kiro_token"));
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
fn apply_lazy_slice_is_visible_to_authenticate() {
    let cache = LocalDispatchCache::empty();
    let mut key = kiro_key("key-lazy", "hash-lazy", vec!["acc"]);
    key.uses_default_account_pool = false;
    cache.apply_lazy_slice(
        key,
        vec![(
            kiro_account("acc", 8.0),
            Some(TokenEntry {
                auth_json: "{}".to_string(),
                updated_at_ms: 1,
                apply_seq: 0,
                last_access_ms: 0,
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
            auth_json: "t1".to_string(),
            updated_at_ms: 100,
            apply_seq: 0,
            last_access_ms: 0,
        });
    cache.apply_hydrate_full(incoming, 150);
    assert_eq!(cache.last_token_seen_ms(), 200);
}
