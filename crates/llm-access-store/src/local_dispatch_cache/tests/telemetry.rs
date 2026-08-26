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
