//! Background hydrate loop. Request-path reads never wait on this task.

use std::{
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

use super::{DispatchCacheConfig, DispatchSource, LocalDispatchCache};

impl LocalDispatchCache {
    /// Spawn the hydrate loop. Safe to call once after attach.
    pub fn start(self: &Arc<Self>, source: Arc<dyn DispatchSource>, config: DispatchCacheConfig) {
        let _ = super::LIVE.set(Arc::clone(self));
        let _ = self.source.set(Arc::clone(&source));
        let cache = Arc::clone(self);
        tokio::spawn(async move {
            run_actor(cache, source, config).await;
        });
    }
}

async fn run_actor(
    cache: Arc<LocalDispatchCache>,
    source: Arc<dyn DispatchSource>,
    config: DispatchCacheConfig,
) {
    let routing_refresh = config.routing_refresh.max(Duration::from_secs(1));
    let token_reconcile = config.token_reconcile.max(Duration::from_secs(1));
    let token_full_scan = config.token_full_scan.max(Duration::from_secs(1));
    let mut routing_interval = tokio::time::interval(routing_refresh);
    let mut token_interval = tokio::time::interval(token_reconcile);
    let mut full_scan_interval = tokio::time::interval(token_full_scan);
    routing_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    token_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    full_scan_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    routing_interval.tick().await;
    token_interval.tick().await;
    full_scan_interval.tick().await;
    hydrate_once(&cache, &source, &config).await;
    loop {
        tokio::select! {
            _ = cache.hydrate_notify.notified() => {
                hydrate_once(&cache, &source, &config).await;
            },
            _ = routing_interval.tick() => {
                hydrate_once(&cache, &source, &config).await;
            },
            _ = full_scan_interval.tick() => {
                token_full_scan_once(&cache, &source).await;
            },
            _ = token_interval.tick() => {
                reconcile_tokens_once(&cache, &source).await;
            },
        }
        while cache.needs_hydrate.swap(false, Ordering::AcqRel) {
            hydrate_once(&cache, &source, &config).await;
        }
    }
}

async fn hydrate_once(
    cache: &LocalDispatchCache,
    source: &Arc<dyn DispatchSource>,
    config: &DispatchCacheConfig,
) {
    cache.needs_hydrate.store(false, Ordering::Release);
    let started_at = super::unix_ms();
    match source.load_replica().await {
        Ok(replica) => {
            cache.apply_hydrate_full(replica, started_at);
            cache.last_hydrate_error.store(Arc::new(None));
            let stats = cache.stats();
            tracing::info!(
                kiro = stats.kiro_accounts,
                keys = stats.keys,
                "local dispatch cache hydrate ok"
            );
            if config.valkey_mirror {
                let snapshot = cache.replica.load_full();
                if let Err(err) = source.mirror_replica(&snapshot).await {
                    tracing::warn!(error = %err, "local dispatch cache valkey mirror failed");
                }
            }
        },
        Err(err) => {
            tracing::error!(error = %err, "local dispatch cache hydrate failed");
            cache
                .last_hydrate_error
                .store(Arc::new(Some(redact_hydrate_error(&err))));
        },
    }
}

async fn reconcile_tokens_once(cache: &LocalDispatchCache, source: &Arc<dyn DispatchSource>) {
    let since_ms = cache.last_token_seen_ms.load(Ordering::Acquire);
    match source.load_token_delta(since_ms).await {
        Ok(delta) => {
            let newest = delta
                .kiro_auth
                .values()
                .chain(delta.codex_auth.values())
                .map(|entry| entry.updated_at_ms)
                .max()
                .unwrap_or(since_ms);
            cache.apply_token_delta(delta);
            if newest > since_ms {
                cache.last_token_seen_ms.store(newest, Ordering::Release);
            }
        },
        Err(err) => {
            tracing::warn!(error = %err, "local dispatch cache token reconcile failed");
        },
    }
}

async fn token_full_scan_once(cache: &LocalDispatchCache, source: &Arc<dyn DispatchSource>) {
    match source.load_token_plane().await {
        Ok(plane) => {
            let newest = plane
                .kiro_auth
                .values()
                .chain(plane.codex_auth.values())
                .map(|entry| entry.updated_at_ms)
                .max()
                .unwrap_or(0);
            cache.apply_token_full_scan(plane);
            if newest > 0 {
                cache.last_token_seen_ms.store(newest, Ordering::Release);
            }
        },
        Err(err) => {
            tracing::warn!(error = %err, "local dispatch cache token full scan failed");
        },
    }
}

fn redact_hydrate_error(err: &anyhow::Error) -> String {
    let text = err.to_string();
    if text.len() > 200 {
        format!("{}…", &text[..200])
    } else {
        text
    }
}
