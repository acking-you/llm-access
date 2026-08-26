//! Background catch-up loop. Request-path reads never wait on this task.
//!
//! Data flow:
//!
//! ```text
//! mutation -> Postgres commit -> generation INCR -> notify
//!                                             |
//! startup / periodic tick --------------------+
//!                                             v
//!                                authoritative Postgres snapshot
//!                                             |
//!                              one serialized replica publication
//!                                             |
//!                         optional Valkey request-cache seeding
//! ```
//!
//! - startup: hydrate immediately; the first request does not wait for it
//! - notify/every 2min: skip only when a configured Valkey generation matches
//! - every 15s: Valkey dirty ZSET (`score >= last_token_seen_ms`) then bounded
//!   Postgres point-loads. One member per account name. Skipped until hydrate.
//! - every 15min: authoritative Postgres auth scan

use std::{
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

use super::{DispatchCacheConfig, DispatchSource, LocalDispatchCache};

impl LocalDispatchCache {
    /// Spawn the hydrate loop once after attach; duplicate starts are ignored.
    pub fn start(self: &Arc<Self>, source: Arc<dyn DispatchSource>, config: DispatchCacheConfig) {
        if self.actor_started.swap(true, Ordering::AcqRel) {
            return;
        }
        super::LIVE.store(Some(Arc::clone(self)));
        if self.source.set(Arc::clone(&source)).is_err() {
            self.actor_started.store(false, Ordering::Release);
            return;
        }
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
    // Tokio intervals yield immediately once. Consume those ticks, then do an
    // explicit hydrate so startup behavior remains obvious and testable.
    routing_interval.tick().await;
    token_interval.tick().await;
    full_scan_interval.tick().await;
    catchup_once(&cache, &source, &config, true).await;
    if cache.needs_hydrate.swap(false, Ordering::AcqRel) {
        catchup_once(&cache, &source, &config, true).await;
    }
    loop {
        tokio::select! {
            _ = cache.hydrate_notify.notified() => {
                // Mutation notifications are authoritative even when Valkey
                // INCR failed or the mutation has no provider generation.
                catchup_once(&cache, &source, &config, true).await;
            },
            _ = routing_interval.tick() => {
                catchup_once(&cache, &source, &config, false).await;
            },
            _ = full_scan_interval.tick() => {
                token_full_scan_once(&cache, &source).await;
            },
            _ = token_interval.tick() => {
                reconcile_tokens_once(&cache, &source).await;
            },
        }
        // Retry once after a generation race. Bound the retry per wake-up so
        // continuous mutations or a failing generation read cannot turn the
        // actor into a tight Postgres loop; the next notify/tick resumes it.
        if cache.needs_hydrate.swap(false, Ordering::AcqRel) {
            catchup_once(&cache, &source, &config, true).await;
        }
    }
}

async fn catchup_once(
    cache: &LocalDispatchCache,
    source: &Arc<dyn DispatchSource>,
    config: &DispatchCacheConfig,
    force: bool,
) {
    cache.needs_hydrate.store(false, Ordering::Release);
    let generations = match source.current_generations().await {
        Ok(value) => value,
        Err(err) => {
            tracing::warn!(error = %err, "local dispatch cache generation read failed");
            None
        },
    };
    if !force && generations.is_some_and(|value| cache.should_skip_catchup(value)) {
        cache.note_hydrate_skip();
        return;
    }
    let started_at = super::unix_ms();
    let started_seq = cache.apply_watermark();
    let started = std::time::Instant::now();
    match source.load_replica().await {
        Ok(replica) => {
            if generations.is_some() {
                match source.current_generations().await {
                    Ok(after) if after != generations => {
                        cache.needs_hydrate.store(true, Ordering::Release);
                        tracing::info!(
                            before = ?generations,
                            after = ?after,
                            "local dispatch generation changed during hydrate; retrying"
                        );
                        return;
                    },
                    Err(err) => {
                        tracing::warn!(error = %err, "local dispatch post-hydrate generation read failed");
                        cache.needs_hydrate.store(true, Ordering::Release);
                        return;
                    },
                    _ => {},
                }
            }
            apply_loaded_replica(
                cache,
                replica,
                started_at,
                started_seq,
                started,
                generations,
                "postgres",
            );
            // A mirror must carry the exact generation validated around this
            // snapshot. When that read failed, keep serving the durable local
            // replica but do not publish entries under an older generation.
            if config.valkey_mirror && generations.is_some() {
                publish_mirror_once(cache, source, config).await;
            }
        },
        Err(err) => {
            tracing::error!(error = %err, "local dispatch cache hydrate failed");
            let summary = summarize_hydrate_error(&err);
            cache
                .last_hydrate_error
                .store(Arc::new(Some(summary.clone())));
            cache.note_job_err("hydrate", elapsed_ms(started), summary);
        },
    }
}

fn apply_loaded_replica(
    cache: &LocalDispatchCache,
    replica: super::replica::DispatchReplica,
    started_at: i64,
    started_seq: u64,
    started: std::time::Instant,
    generations: Option<(i64, i64)>,
    source: &'static str,
) {
    cache.apply_hydrate_full(replica, started_at, started_seq);
    if let Some((kiro, codex)) = generations {
        cache.set_last_generations(kiro, codex);
    }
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
        return;
    }
    let started = std::time::Instant::now();
    let snapshot = cache.replica.load_full();
    let result = source
        .mirror_replica(&snapshot, cache.last_generations())
        .await;
    cache.note_mirror(result.is_ok());
    let mirror_ms = elapsed_ms(started);
    match result {
        Ok(()) => {
            cache.note_hydrate_source("mirror");
            cache.note_job_ok("valkey_mirror", mirror_ms);
        },
        Err(err) => {
            let summary = summarize_hydrate_error(&err);
            cache.note_job_err("valkey_mirror", mirror_ms, summary.clone());
            tracing::warn!(error = %summary, "local dispatch cache Valkey mirror failed");
        },
    }
}

async fn reconcile_tokens_once(cache: &LocalDispatchCache, source: &Arc<dyn DispatchSource>) {
    if !cache.hydrated() {
        return;
    }
    let since_ms = cache.last_token_seen_ms.load(Ordering::Acquire);
    let started = std::time::Instant::now();
    match source.load_token_delta(since_ms).await {
        Ok(delta) => {
            cache.apply_token_delta(delta);
            cache.note_job_ok("token_reconcile", elapsed_ms(started));
        },
        Err(err) => {
            tracing::warn!(error = %err, "local dispatch cache token reconcile failed");
            cache.note_job_err(
                "token_reconcile",
                elapsed_ms(started),
                summarize_hydrate_error(&err),
            );
        },
    }
}

async fn token_full_scan_once(cache: &LocalDispatchCache, source: &Arc<dyn DispatchSource>) {
    let started = std::time::Instant::now();
    let started_seq = cache.apply_watermark();
    match source.load_token_plane().await {
        Ok(plane) => {
            apply_token_plane(cache, plane, started_seq);
            cache.note_job_ok("token_full_scan", elapsed_ms(started));
        },
        Err(err) => {
            tracing::warn!(error = %err, "local dispatch cache token full scan failed");
            cache.note_job_err(
                "token_full_scan",
                elapsed_ms(started),
                summarize_hydrate_error(&err),
            );
        },
    }
}

fn apply_token_plane(
    cache: &LocalDispatchCache,
    plane: super::replica::TokenPlane,
    preserve_after_seq: u64,
) {
    cache.apply_token_full_scan(plane, preserve_after_seq);
}

fn elapsed_ms(started: std::time::Instant) -> u64 {
    started.elapsed().as_millis().min(u64::MAX as u128) as u64
}

pub(super) fn summarize_hydrate_error(err: &anyhow::Error) -> String {
    let text = err.to_string();
    if text.len() > 200 {
        let mut end = 200;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}…", &text[..end])
    } else {
        text
    }
}
