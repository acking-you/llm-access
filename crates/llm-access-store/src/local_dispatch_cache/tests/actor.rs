use super::*;

#[test]
fn request_path_reads_ready_replica_without_source() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    let key = cache.authenticate("hash-1").expect("key");
    let report = cache.resolve_kiro(&key);
    assert_eq!(report.routes.len(), 1);
    assert_eq!(report.timing.source, "local_memory");
    assert_eq!(report.timing.terminal_layer, "local_memory");
    assert!(!report.timing.route_fallback);
    assert_eq!(cache.stats().algorithm, "lru_tokens");
    cache
        .direct_kiro_route(&report.routes[0].account_name)
        .expect("direct route");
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
