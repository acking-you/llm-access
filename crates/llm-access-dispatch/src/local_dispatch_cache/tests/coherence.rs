use super::*;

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
    let overlay = cache
        .direct_kiro_route(&route.account_name)
        .expect("direct route");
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
    });

    cache.apply_account_delete(PROVIDER_KIRO, "a", 50);

    let key = cache.authenticate("hash-1").expect("key");
    let route = cache.resolve_kiro(&key).routes.pop().expect("route");
    assert_eq!(
        cache
            .direct_kiro_route(&route.account_name)
            .expect("direct route")
            .auth_json,
        "recreated"
    );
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
    cache.apply_lazy_slice(stale_key, Vec::new());

    assert!(cache.authenticate("hash-1").is_none());

    let mut recreated = kiro_key("key-1", "hash-1", vec!["a"]);
    recreated.key_updated_at_ms = 60;
    cache.apply_lazy_slice(recreated, Vec::new());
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
fn credit_reserve_never_repopulates_a_small_pool_and_preserves_admission() {
    let cache = ready_cache_with_kiro(&["paid", "floor", "zero", "failed"], 0.0);
    let key = cache.authenticate("hash-1").expect("key");
    cache.rcu_for_test(|snapshot| {
        let rows = &mut snapshot.routing.kiro_accounts;
        let mut floor = kiro_account("floor", 3.0);
        floor.minimum_remaining_credits_before_block = 3.0;
        rows.insert("floor".into(), floor);
        let mut failed = kiro_account("failed", 0.0);
        failed.cached_balance = None;
        failed.cached_cache.as_mut().expect("cache").status = "error".into();
        rows.insert("failed".into(), failed);
    });
    let empty = cache.resolve_kiro(&key);
    assert_eq!(empty.timing.credit_skipped_count, 4);
    assert!(empty.routes.is_empty());
    let policy = empty
        .admission_only
        .expect("key policy for controlled fallback");
    assert!(
        policy.account_name.is_empty() && policy.auth_json.is_empty() && policy.proxy.is_none()
    );
    assert!(!policy.credit_allows_dispatch());
    cache.rcu_for_test(|snapshot| {
        snapshot
            .routing
            .kiro_accounts
            .insert("paid".into(), kiro_account("paid", 4.0));
    });
    let one = cache.resolve_kiro(&key);
    assert_eq!(one.timing.credit_skipped_count, 3);
    assert_eq!(one.routes.len(), 1);
    assert_eq!(one.routes[0].account_name, "paid");
    assert!(one.admission_only.is_none());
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
            upstream_current_usage: None,
            local_credit_usage: None,
            local_credit_missing_events: None,
            local_credit_history_complete: None,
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
    });
    cache.apply_hydrate_full(hydrate_snapshot_keeping_keys(&cache), 10, 0);
    let key = cache.authenticate("hash-1").expect("key");
    let route = cache.resolve_kiro(&key).routes.pop().expect("route");
    assert_eq!(
        cache
            .direct_kiro_route(&route.account_name)
            .expect("direct route")
            .auth_json,
        "keep"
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
        kiro_rate_limit_cooldown_seconds: 7,
        ..crate::records::RuntimeConfigRecord::default()
    };
    cache.apply_runtime_config(first);
    assert_eq!(
        cache.replica.load().routing.keys_by_id["key-1"]
            .policy
            .rate_limit_cooldown_seconds,
        7
    );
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
        kiro_rate_limit_cooldown_seconds: 61,
        ..crate::records::RuntimeConfigRecord::default()
    };
    cache.apply_runtime_config(second);
    let key = cache
        .authenticate("hash-1")
        .expect("key after runtime update");
    assert_eq!(cache.resolve_kiro(&key).routes[0].rate_limit_cooldown_seconds, 61);

    assert_eq!(
        cache.replica.load().routing.keys_by_id["key-1"]
            .policy
            .rate_limit_cooldown_seconds,
        61
    );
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
fn apply_lazy_slice_is_visible_to_authenticate() {
    let cache = LocalDispatchCache::empty();
    let mut key = kiro_key("key-lazy", "hash-lazy", vec!["acc"]);
    key.uses_default_account_pool = false;
    cache.apply_lazy_slice(key, vec![(
        kiro_account("acc", 8.0),
        Some(TokenEntry {
            auth_json: "{}".into(),
            updated_at_ms: 1,
            apply_seq: 0,
        }),
    )]);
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
    });
    let mut stale_account = kiro_account("acc", 8.0);
    stale_account.status = "disabled".to_string();
    stale_account.account_updated_at_ms = 50;
    cache.apply_lazy_slice(kiro_key("key-1", "hash-1", vec!["acc"]), vec![(
        stale_account,
        Some(TokenEntry {
            auth_json: "stale".into(),
            updated_at_ms: 50,
            apply_seq: 0,
        }),
    )]);

    let key = cache.authenticate("hash-1").expect("key");
    let route = cache.resolve_kiro(&key).routes.pop().expect("active route");
    assert_eq!(
        cache
            .direct_kiro_route(&route.account_name)
            .expect("direct route")
            .auth_json,
        "fresh"
    );
}
