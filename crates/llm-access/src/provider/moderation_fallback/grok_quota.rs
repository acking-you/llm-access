//! Reuse a recent *whole-pool* refusal from the local managed Grok service.
//! No background probes. A single remote 402 cannot suppress a funded peer.
use std::{num::NonZeroUsize, sync::LazyLock};

use lru::LruCache;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use tokio::time::Instant;

use super::*;

#[derive(Clone, Copy)]
struct Window {
    state: &'static str,
    until: Instant,
}

static EMPTY: LazyLock<Mutex<LruCache<[u8; 32], Window>>> = LazyLock::new(|| {
    Mutex::new(LruCache::new(NonZeroUsize::new(1024).expect("positive capacity")))
});

fn scope(config: &ModerationFallbackConfig) -> Option<[u8; 32]> {
    if config.provider_type != "cursor"
        || !protected::is_grok(&config.model)
        || config.node.as_ref().is_some_and(|n| n.protocol.is_some())
        || config.api_key.trim().is_empty()
        || liftgate::reserved_url(&config.base_url)
    {
        return None;
    }
    let url = url::Url::parse(&config.base_url).ok()?;
    if !matches!(url.scheme(), "http" | "https")
        || !matches!(url.host(), Some(url::Host::Ipv4(ip)) if ip.is_loopback())
            && !matches!(url.host(), Some(url::Host::Ipv6(ip)) if ip.is_loopback())
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    let mut digest = Sha256::new();
    for field in [url.as_str(), config.api_key.trim(), config.model.trim()] {
        digest.update((field.len() as u64).to_be_bytes());
        digest.update(field.as_bytes());
    }
    Some(digest.finalize().into())
}

pub(super) fn remember(config: &ModerationFallbackConfig, state: &str, retry_after: Option<u64>) {
    // Only these states mean that the managed service inspected *all*
    // candidates and none could be sent. Do not remember probe contention.
    let state = match state {
        "snapshot" => "snapshot",
        "cached" => "cached",
        _ => return,
    };
    let Some(seconds) = retry_after
        .and_then(|s| s.checked_sub(1))
        .filter(|s| *s > 0)
    else {
        return;
    };
    let Some(key) = scope(config) else {
        return;
    };
    let until = Instant::now() + Duration::from_secs(seconds.min(60));
    EMPTY.lock().put(key, Window {
        state,
        until,
    });
}

pub(super) fn skip(config: &ModerationFallbackConfig) -> Option<Value> {
    let key = scope(config)?;
    let mut memo = EMPTY.lock();
    let window = memo.get(&key).copied()?;
    let now = Instant::now();
    if now >= window.until {
        memo.pop(&key);
        return None;
    }
    let left = window.until.saturating_duration_since(now);
    Some(json!({"grok_balance":{"state":window.state,"sent_to_upstream":false,
        "managed_service_contacted":false,
        "route_recheck_ms":left.as_millis().max(1)}}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn cache_requires_whole_local_pool_and_never_extends_on_read() {
        let mut config = ModerationFallbackConfig::from(&AdminRuntimeConfig {
            moderation_fallback_base_url: "http://127.0.0.1:6341".into(),
            moderation_fallback_api_key: "quota-test-fixture".into(),
            moderation_fallback_model: "grok-4.7".into(),
            ..Default::default()
        });
        for state in ["exhausted", "checking", "unknown"] {
            remember(&config, state, Some(600));
            assert!(skip(&config).is_none());
        }
        remember(&config, "snapshot", None);
        assert!(skip(&config).is_none());
        remember(&config, "snapshot", Some(3600));
        let original = config.clone();
        assert_eq!(skip(&config).expect("hit")["grok_balance"]["route_recheck_ms"], 60_000);
        config.api_key.push('2');
        assert!(skip(&config).is_none());
        config = original.clone();
        config.model = "grok-4.6".into();
        assert!(skip(&config).is_none());
        config = original.clone();
        config.base_url = "https://example.invalid".into();
        remember(&config, "cached", Some(300));
        assert!(skip(&config).is_none());
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(skip(&original).is_none());
        remember(&original, "cached", Some(18));
        assert!(skip(&original).is_some());
        tokio::time::advance(Duration::from_secs(17)).await;
        assert!(skip(&original).is_none());
    }
}
