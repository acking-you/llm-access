//! Background catch-up loop. Request-path reads never wait on this task.
//!
//! Cadence after the startup tick is consumed:
//! - notify (local mutation, replica already live): SET Valkey, no Postgres
//! - notify while cold: Valkey catch-up, Postgres only if the shared plane is
//!   empty
//! - every 45s: skip when generation is unchanged; otherwise same catch-up
//! - every 5s: incremental token delta (`updated_at_ms > since`)
//! - every 5min: Valkey token scan; Postgres full auth scan only if still cold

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
    loop {
        tokio::select! {
            _ = cache.hydrate_notify.notified() => {
                on_local_publish_or_catchup(&cache, &source, &config).await;
            },
            _ = routing_interval.tick() => {
                catchup_once(&cache, &source, &config).await;
            },
            _ = full_scan_interval.tick() => {
                token_full_scan_once(&cache, &source).await;
            },
            _ = token_interval.tick() => {
                reconcile_tokens_once(&cache, &source).await;
            },
        }
        while cache.needs_hydrate.swap(false, Ordering::AcqRel) {
            on_local_publish_or_catchup(&cache, &source, &config).await;
        }
    }
}

async fn on_local_publish_or_catchup(
    cache: &LocalDispatchCache,
    source: &Arc<dyn DispatchSource>,
    config: &DispatchCacheConfig,
) {
    if cache.hydrated() {
        publish_mirror_once(cache, source, config).await;
    } else {
        catchup_once(cache, source, config).await;
    }
}

async fn catchup_once(
    cache: &LocalDispatchCache,
    source: &Arc<dyn DispatchSource>,
    config: &DispatchCacheConfig,
) {
    cache.needs_hydrate.store(false, Ordering::Release);
    let generations = match source.current_generations().await {
        Ok(value) => value,
        Err(err) => {
            tracing::warn!(error = %err, "local dispatch cache generation read failed");
            (0, 0)
        },
    };
    if cache.should_skip_catchup(generations) {
        cache.note_hydrate_skip();
        return;
    }
    let started_at = super::unix_ms();
    let started = std::time::Instant::now();
    match source.load_shared_replica().await {
        Ok(Some(replica)) => {
            apply_loaded_replica(cache, replica, started_at, started, generations, "valkey");
            return;
        },
        Ok(None) => {},
        Err(err) => {
            tracing::warn!(error = %err, "local dispatch cache valkey catch-up failed");
        },
    }
    match source.load_replica().await {
        Ok(replica) => {
            apply_loaded_replica(cache, replica, started_at, started, generations, "postgres");
            if config.valkey_mirror {
                publish_mirror_once(cache, source, config).await;
            }
        },
        Err(err) => {
            tracing::error!(error = %err, "local dispatch cache hydrate failed");
            let redacted = redact_hydrate_error(&err);
            cache
                .last_hydrate_error
                .store(Arc::new(Some(redacted.clone())));
            cache.note_job_err("hydrate", elapsed_ms(started), redacted);
        },
    }
}

fn apply_loaded_replica(
    cache: &LocalDispatchCache,
    replica: super::replica::DispatchReplica,
    started_at: i64,
    started: std::time::Instant,
    generations: (i64, i64),
    source: &'static str,
) {
    cache.apply_hydrate_full(replica, started_at);
    cache.set_last_generations(generations.0, generations.1);
    cache.last_hydrate_error.store(Arc::new(None));
    cache.note_hydrate_source(source);
    cache.note_job_ok("hydrate", elapsed_ms(started));
    let stats = cache.stats();
    tracing::info!(
        kiro = stats.kiro_accounts,
        keys = stats.keys,
        source,
        "local dispatch cache hydrate ok"
    );
}

async fn publish_mirror_once(
    cache: &LocalDispatchCache,
    source: &Arc<dyn DispatchSource>,
    config: &DispatchCacheConfig,
) {
    if !config.valkey_mirror {
        cache.note_hydrate_source("mirror");
        return;
    }
    let started = std::time::Instant::now();
    let snapshot = cache.replica.load_full();
    let ok = source.mirror_replica(&snapshot).await.is_ok();
    cache.note_mirror(ok);
    let mirror_ms = elapsed_ms(started);
    if ok {
        if let Ok(generations) = source.current_generations().await {
            cache.set_last_generations(generations.0, generations.1);
        }
        cache.note_hydrate_source("mirror");
        cache.note_job_ok("valkey_mirror", mirror_ms);
    } else {
        cache.note_job_err("valkey_mirror", mirror_ms, "valkey SET mirror failed".to_string());
        tracing::warn!("local dispatch cache valkey mirror failed");
    }
}

async fn reconcile_tokens_once(cache: &LocalDispatchCache, source: &Arc<dyn DispatchSource>) {
    let since_ms = cache.last_token_seen_ms.load(Ordering::Acquire);
    let started = std::time::Instant::now();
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
            cache.note_job_ok("token_reconcile", elapsed_ms(started));
        },
        Err(err) => {
            tracing::warn!(error = %err, "local dispatch cache token reconcile failed");
            cache.note_job_err("token_reconcile", elapsed_ms(started), redact_hydrate_error(&err));
        },
    }
}

async fn token_full_scan_once(cache: &LocalDispatchCache, source: &Arc<dyn DispatchSource>) {
    let started = std::time::Instant::now();
    match source.load_shared_token_plane().await {
        Ok(Some(plane)) => {
            apply_token_plane(cache, plane);
            cache.note_job_ok("token_full_scan", elapsed_ms(started));
            return;
        },
        Ok(None) if cache.hydrated() => {
            cache.note_job_ok("token_full_scan", elapsed_ms(started));
            return;
        },
        Ok(None) => {},
        Err(err) => {
            tracing::warn!(error = %err, "local dispatch cache valkey token scan failed");
            if cache.hydrated() {
                cache.note_job_err(
                    "token_full_scan",
                    elapsed_ms(started),
                    redact_hydrate_error(&err),
                );
                return;
            }
        },
    }
    match source.load_token_plane().await {
        Ok(plane) => {
            apply_token_plane(cache, plane);
            cache.note_job_ok("token_full_scan", elapsed_ms(started));
        },
        Err(err) => {
            tracing::warn!(error = %err, "local dispatch cache token full scan failed");
            cache.note_job_err("token_full_scan", elapsed_ms(started), redact_hydrate_error(&err));
        },
    }
}

fn apply_token_plane(cache: &LocalDispatchCache, plane: super::replica::TokenPlane) {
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
}

fn elapsed_ms(started: std::time::Instant) -> u64 {
    started.elapsed().as_millis().min(u64::MAX as u128) as u64
}

fn redact_hydrate_error(err: &anyhow::Error) -> String {
    let text = err.to_string();
    if text.len() > 200 {
        format!("{}…", &text[..200])
    } else {
        text
    }
}
