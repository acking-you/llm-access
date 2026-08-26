use super::*;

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
    assert!(cache.direct_kiro_route(&cold.account_name).is_none());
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
    assert!(cache.direct_kiro_route(&route.account_name).is_some());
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
