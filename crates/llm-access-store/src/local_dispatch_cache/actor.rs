//! Background hydrate loop. Request-path reads never wait on this task.

use std::{sync::Arc, time::Duration};

use super::{DispatchCacheConfig, DispatchSource, LocalDispatchCache};

impl LocalDispatchCache {
    /// Spawn the hydrate loop. Safe to call once after attach.
    pub fn start(self: &Arc<Self>, source: Arc<dyn DispatchSource>, config: DispatchCacheConfig) {
        let _ = super::LIVE.set(Arc::clone(self));
        let _ = self.source.set(Arc::clone(&source));
        let cache = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                match source.load_replica().await {
                    Ok(replica) => {
                        let started_at = replica.routing.last_hydrate_started_at_ms;
                        cache.apply_hydrate_full(replica, started_at);
                        cache.last_hydrate_error.store(Arc::new(None));
                        tracing::info!(
                            kiro = cache.stats().kiro_accounts,
                            keys = cache.stats().keys,
                            "local dispatch cache hydrate ok"
                        );
                    },
                    Err(err) => {
                        tracing::error!(error = %err, "local dispatch cache hydrate failed");
                        cache
                            .last_hydrate_error
                            .store(Arc::new(Some(redact_hydrate_error(&err))));
                    },
                }
                tokio::time::sleep(config.routing_refresh.max(Duration::from_secs(1))).await;
            }
        });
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
