use super::*;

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
                us: Some(4_000),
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
    assert_eq!(report.timing.passes[0].total_us, 4_000);
    let stats = cache.stats();
    assert_eq!(stats.last_fill_layer.as_deref(), Some("valkey"));
    assert_eq!(stats.resolve_layers[0].misses, 1);
    assert_eq!(stats.resolve_layers[1].terminal_hits, 1);
    assert_eq!(stats.resolve_layers[1].last_us, 4_000);
    assert_eq!(stats.memory.total_bytes(), stats.estimated_bytes);
    let again = cache.resolve_kiro(&key);
    assert_eq!(again.timing.terminal_layer, "local_memory");
    assert_eq!(again.timing.layers.len(), 1);
}

#[test]
fn auth_latency_tracks_average_max_and_last_at_microsecond_precision() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    cache.note_auth(true, 12);
    cache.note_auth(false, 48);

    let stats = cache.stats();
    assert_eq!(stats.auth_hits, 1);
    assert_eq!(stats.auth_misses, 1);
    assert_eq!(stats.auth_lookup_total_us, 60);
    assert_eq!(stats.auth_lookup_avg_us, 30);
    assert_eq!(stats.auth_lookup_max_us, 48);
    assert_eq!(stats.auth_lookup_last_us, 48);
}

#[test]
fn disabled_account_upsert_removes_route_token_and_key_membership() {
    let cache = ready_cache_with_kiro(&["a", "b"], 10.0);
    let mut disabled = kiro_account("a", 10.0);
    disabled.disabled = true;
    disabled.account_updated_at_ms = 2;

    cache.apply_kiro_account_upsert(disabled, None);

    let replica = cache.replica.load();
    assert!(!replica.routing.kiro_accounts.contains_key("a"));
    assert!(!replica.tokens.kiro_auth.contains_key("a"));
    assert_eq!(replica.routing.keys_by_id["key-1"].selected_account_names, vec!["b".to_string()]);
}

#[test]
fn disabled_token_update_does_not_reinsert_auth_payload() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    cache.apply_token_update(TokenApply {
        provider: PROVIDER_KIRO,
        account_name: "a".to_string(),
        auth_json: r#"{"disabled":true,"token":"secret"}"#.to_string(),
        updated_at_ms: 3,
        status: KEY_STATUS_ACTIVE.to_string(),
        last_error: None,
        last_refresh_at_ms: None,
        profile_arn: None,
        user_id: None,
        account_id: None,
    });

    let replica = cache.replica.load();
    assert!(!replica.routing.kiro_accounts.contains_key("a"));
    assert!(!replica.tokens.kiro_auth.contains_key("a"));
}

#[test]
fn lazy_slice_removes_disabled_accounts_from_key_membership() {
    let cache = LocalDispatchCache::empty();
    let mut disabled = kiro_account("a", 10.0);
    disabled.disabled = true;
    let enabled = kiro_account("b", 10.0);

    cache.apply_lazy_slice(
        kiro_key("lazy-key", "lazy-hash", vec!["a", "b"]),
        vec![(disabled, None), (enabled, None)],
        Vec::new(),
    );

    let replica = cache.replica.load();
    assert!(!replica.routing.kiro_accounts.contains_key("a"));
    assert!(replica.routing.kiro_accounts.contains_key("b"));
    assert_eq!(
        replica.routing.keys_by_id["lazy-key"].selected_account_names,
        vec!["b".to_string()]
    );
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
    let summary = crate::local_dispatch_cache::actor::summarize_hydrate_error(&error);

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
