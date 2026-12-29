//! Only physical Kiro sends update this bounded, process-local projection.
//! An older completion or a managed fallback cannot replace a newer send.

use std::{
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicU64, Ordering},
        LazyLock,
    },
};

use lru::LruCache;
use parking_lot::Mutex;
use serde::Serialize;

use super::{Attempt, Trace, Wire};

#[derive(Clone, Serialize)]
pub(in crate::provider) struct Recent {
    #[serde(skip)]
    id: u64,
    protocol: Wire,
    scope: &'static str,
    model: Option<String>,
    started_at_ms: i64,
    elapsed_ms: Option<u64>,
    status_code: Option<u16>,
    outcome: &'static str,
    layer_status: Option<u16>,
    usage_id: Option<String>,
}

static LATEST: LazyLock<Mutex<LruCache<String, Recent>>> = LazyLock::new(|| {
    Mutex::new(LruCache::new(NonZeroUsize::new(8192).expect("positive capacity")))
});

pub(in crate::provider) fn latest(account: &str) -> Option<Recent> {
    LATEST.lock().peek(account).cloned()
}

pub(super) fn start(send: &Attempt) -> Option<u64> {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    if !matches!(send.protocol, Wire::KiroGenerate | Wire::KiroResponses | Wire::KiroMcp) {
        return None;
    }
    let mut latest = LATEST.lock();
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    latest.put(send.account_name.clone(), Recent {
        id,
        protocol: send.protocol,
        scope: send.scope,
        model: send.model.clone(),
        started_at_ms: send.started_at_ms,
        elapsed_ms: None,
        status_code: None,
        outcome: send.outcome,
        layer_status: None,
        usage_id: None,
    });
    Some(id)
}

fn update(send: &Attempt, f: impl FnOnce(&mut Recent)) {
    let Some(id) = send.activity_id else { return };
    if let Some(row) = LATEST
        .lock()
        .peek_mut(&send.account_name)
        .filter(|r| r.id == id)
    {
        f(row);
    }
}

pub(super) fn finish(send: &Attempt) {
    update(send, |row| {
        row.elapsed_ms = send.elapsed_ms;
        row.status_code = send.status_code;
        row.outcome = send.outcome;
    });
}

impl Trace {
    /// Link every account tried to the durable Usage record. A layer's final
    /// result belongs only to its last send, never to an earlier retry.
    pub(in crate::provider) fn attach_usage(
        &self,
        usage_id: &str,
        account: Option<&str>,
        status: Option<u16>,
    ) {
        let layers = self.layers.lock();
        let Some(layer) = layers.get(&self.index) else { return };
        for (index, send) in layer.sends.iter().enumerate() {
            update(send, |row| {
                row.usage_id = Some(usage_id.to_owned());
                if index + 1 == layer.sends.len() && account == Some(&send.account_name) {
                    row.layer_status = status;
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{super::SendInfo, *};

    fn info(account: &'static str) -> SendInfo<'static> {
        SendInfo {
            protocol: Wire::KiroGenerate,
            account,
            model: Some("model"),
            scope: "inference",
        }
    }

    #[test]
    fn older_completion_and_managed_fallback_cannot_replace_latest_send() {
        let account = "activity-concurrent";
        let slow = Trace::default();
        let fast = Trace::default();
        let older = slow.start(info(account));
        let newer = fast.start(info(account));
        drop(older);
        slow.attach_usage("old", Some(account), Some(502));
        assert_eq!(latest(account).expect("activity record").outcome, "in_flight");
        drop(newer);
        fast.timed_out();
        fast.attach_usage("new", Some(account), Some(504));
        let managed = fast.at(1);
        drop(managed.start(SendInfo {
            protocol: Wire::OpenaiResponses,
            ..info(account)
        }));
        managed.attach_usage("other", Some(account), Some(200));
        let row = latest(account).expect("activity record");
        assert_eq!(row.outcome, "timeout");
        assert_eq!(row.layer_status, Some(504));
        assert_eq!(row.usage_id.as_deref(), Some("new"));
        assert!(serde_json::to_value(fast).expect("activity record")[0]
            .get("activity_id")
            .is_none());
    }

    #[test]
    fn same_level_retry_keeps_each_physical_result() {
        let trace = Trace::default();
        for (name, status) in [("activity-retry-a", 429), ("activity-retry-b", 200)] {
            let mut send = trace.start(info(name));
            send.status = Some(status);
            send.outcome = "headers_received";
        }
        trace.attach_usage("root", Some("activity-retry-b"), Some(502));
        let first = latest("activity-retry-a").expect("activity record");
        let last = latest("activity-retry-b").expect("activity record");
        assert_eq!(first.status_code, Some(429));
        assert_eq!(first.layer_status, None);
        assert_eq!(first.usage_id.as_deref(), Some("root"));
        assert_eq!(last.status_code, Some(200));
        assert_eq!(last.layer_status, Some(502));
    }
}
