//! Cloud Code usage is recorded before either public protocol conversion.
use axum::response::Response;
use llm_access_managed_protocol::{
    monitor::MonitorHandle,
    usage::{UsageProvenance, UsageProvenanceHandle},
};
use serde_json::Value;

pub(crate) struct UsageTracker {
    pub handle: UsageProvenanceHandle,
    monitor: Option<MonitorHandle>,
    request_id: String,
    candidates: Option<u64>,
}

impl UsageTracker {
    pub fn new(monitor: Option<MonitorHandle>, request_id: String) -> Self {
        Self {
            handle: UsageProvenanceHandle::default(),
            monitor,
            request_id,
            candidates: None,
        }
    }

    pub fn observe(&mut self, response: &Value) {
        let Some(metadata) = response
            .get("usageMetadata")
            .filter(|value| value.is_object())
        else {
            return;
        };
        let mut usage = self.handle.snapshot();
        self.candidates = metadata["candidatesTokenCount"]
            .as_u64()
            .or(self.candidates);
        // Google defines promptTokenCount as inclusive of cached input and
        // totalTokenCount as prompt + candidates + thoughts. Cache creation
        // is a separate API; omitted cache/thought counters represent zero.
        let reasoning = metadata["thoughtsTokenCount"]
            .as_u64()
            .or(usage.reasoning_tokens)
            .unwrap_or(0);
        let cached = metadata["cachedContentTokenCount"]
            .as_u64()
            .or(usage.cache_read_tokens)
            .unwrap_or(0);
        usage.record(
            metadata["promptTokenCount"].as_u64(),
            self.candidates
                .and_then(|count| count.checked_add(reasoning)),
            Some(cached),
            Some(0),
            Some(reasoning),
        );
        if let Some(monitor) = &self.monitor {
            monitor.usage_provenance_updated(&self.request_id, usage.clone());
            monitor.provider_usage_details_updated(&self.request_id, metadata.clone());
        }
        self.handle.set(usage);
    }

    pub fn snapshot(&self) -> UsageProvenance {
        self.handle.snapshot()
    }

    pub fn attach(&self, mut response: Response) -> Response {
        response.extensions_mut().insert(self.handle.clone());
        response
    }
}

#[cfg(test)]
mod tests {
    use llm_access_managed_protocol::monitor::EndpointKind;
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn provider_counts_reach_completion_without_double_counting_cache_or_thoughts() {
        let (monitor, mut completed) = MonitorHandle::with_completion_channel();
        monitor.request_started("usage", None, EndpointKind::Messages);
        let mut tracker = UsageTracker::new(Some(monitor.clone()), "usage".into());
        let raw = json!({"usageMetadata":{"promptTokenCount":100,"cachedContentTokenCount":70,"candidatesTokenCount":8,"thoughtsTokenCount":12,"totalTokenCount":120}});
        tracker.observe(&raw);
        tracker.observe(&raw);
        tracker.observe(&json!({"usageMetadata":{"promptTokenCount":100}}));
        monitor.request_completed("usage", 200, None, None);
        let event = completed.recv().await.expect("completion");
        let usage = event.usage_provenance.expect("provider usage");
        assert!(usage.complete());
        assert_eq!(usage.messages_counts(), (30, 20, Some(70), Some(0)));
        assert_eq!(usage.responses_usage()["total_tokens"], 120);
        assert_eq!(usage.responses_usage()["output_tokens_details"]["reasoning_tokens"], 12);
        assert_eq!(event.provider_usage_details, Some(json!({"promptTokenCount":100})));
    }

    #[test]
    fn absent_usage_stays_unknown_and_partial_snapshots_preserve_known_counts() {
        let mut tracker = UsageTracker::new(None, "partial".into());
        tracker.observe(&json!({"candidates":[]}));
        assert!(!tracker.snapshot().complete());
        assert!(tracker.snapshot().responses_usage().is_null());
        tracker.observe(&json!({"usageMetadata":{"promptTokenCount":12}}));
        assert!(!tracker.snapshot().complete());
        tracker.observe(&json!({"usageMetadata":{"candidatesTokenCount":8}}));
        assert_eq!(tracker.snapshot().messages_counts(), (12, 8, Some(0), Some(0)));
        assert!(tracker.snapshot().complete());
    }
}
