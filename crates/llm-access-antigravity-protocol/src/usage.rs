//! Cloud Code usage is recorded before either public protocol conversion.
use axum::{http::StatusCode, response::Response};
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
    current: UsageProvenance,
    completed: Option<UsageProvenance>,
    cache_hit_rate_bps: Option<u16>,
    call_metadata: Value,
    completed_metadata: Vec<Value>,
}

impl UsageTracker {
    pub fn new(monitor: Option<MonitorHandle>, request_id: String) -> Self {
        Self {
            handle: UsageProvenanceHandle::default(),
            monitor,
            request_id,
            candidates: None,
            current: UsageProvenance::default(),
            completed: None,
            cache_hit_rate_bps: None,
            call_metadata: Value::Null,
            completed_metadata: Vec::new(),
        }
    }

    pub fn with_cache_hit_rate_bps(mut self, rate: Option<u16>) -> Self {
        self.cache_hit_rate_bps = rate;
        self.current.cursor_cache_hit_rate_bps = rate;
        self
    }

    pub fn observe(&mut self, response: &Value) {
        let Some(metadata) = response
            .get("usageMetadata")
            .filter(|value| value.is_object())
        else {
            return;
        };
        let mut usage = self.current.clone();
        self.candidates = metadata["candidatesTokenCount"]
            .as_u64()
            .or(self.candidates);
        // Google defines promptTokenCount as inclusive of cached input and
        // totalTokenCount as prompt + candidates + thoughts. Cache creation
        // is a separate API. Preserve an omitted cache counter as unknown so
        // the managed per-key estimate can fill it without relabeling an
        // explicitly reported zero.
        let reasoning = metadata["thoughtsTokenCount"]
            .as_u64()
            .or(usage.reasoning_tokens)
            .unwrap_or(0);
        let cached = metadata["cachedContentTokenCount"]
            .as_u64()
            .or(usage.cache_read_tokens)
            // Standalone protocol tests and non-managed callers retain the
            // historical zero breakdown; managed requests keep the field
            // unknown so their per-key policy can estimate it.
            .or_else(|| (self.cache_hit_rate_bps.is_none()).then_some(0));
        let cache_write = usage
            .cache_write_tokens
            .or_else(|| (self.cache_hit_rate_bps.is_none()).then_some(0));
        usage.record(
            metadata["promptTokenCount"].as_u64(),
            self.candidates
                .and_then(|count| count.checked_add(reasoning)),
            cached,
            cache_write,
            Some(reasoning),
        );
        self.current = usage;
        self.call_metadata = metadata.clone();
        let usage = self.aggregate();
        if let Some(monitor) = &self.monitor {
            monitor.usage_provenance_updated(&self.request_id, usage.clone());
            let mut details = metadata.clone();
            if !self.completed_metadata.is_empty() {
                let mut calls = self.completed_metadata.clone();
                calls.push(details);
                details = serde_json::json!({
                    "promptTokenCount":usage.input_tokens,
                    "candidatesTokenCount":usage.output_tokens.zip(usage.reasoning_tokens).and_then(|(output, reasoning)|output.checked_sub(reasoning)),
                    "thoughtsTokenCount":usage.reasoning_tokens,
                    "cachedContentTokenCount":usage.cache_read_tokens,
                    "antigravity_requests":calls,
                });
            }
            monitor.provider_usage_details_updated(&self.request_id, details);
        }
        self.handle.set(usage);
    }

    fn aggregate(&self) -> UsageProvenance {
        let Some(previous) = &self.completed else { return self.current.clone() };
        let add = |a: Option<u64>, b: Option<u64>| a.zip(b).and_then(|(a, b)| a.checked_add(b));
        UsageProvenance {
            input_tokens: add(previous.input_tokens, self.current.input_tokens),
            output_tokens: add(previous.output_tokens, self.current.output_tokens),
            cache_read_tokens: add(previous.cache_read_tokens, self.current.cache_read_tokens),
            cache_write_tokens: add(previous.cache_write_tokens, self.current.cache_write_tokens),
            reasoning_tokens: add(previous.reasoning_tokens, self.current.reasoning_tokens),
            cursor_cache_hit_rate_bps: self.cache_hit_rate_bps,
            ..Default::default()
        }
    }

    /// Commit one successful RPC. Missing usage remains unknown in the total.
    pub fn finish_call(&mut self) {
        let total = self.aggregate();
        self.handle.set(total.clone());
        if let Some(monitor) = &self.monitor {
            monitor.usage_provenance_updated(&self.request_id, total.clone());
        }
        self.completed = Some(total);
        self.completed_metadata
            .push(std::mem::take(&mut self.call_metadata));
        self.current = UsageProvenance {
            cursor_cache_hit_rate_bps: self.cache_hit_rate_bps,
            ..Default::default()
        };
        self.candidates = None;
    }

    pub fn snapshot(&self) -> UsageProvenance {
        self.handle.snapshot()
    }

    pub fn attach(&self, mut response: Response) -> Response {
        response.extensions_mut().insert(self.handle.clone());
        response
    }

    pub fn failed(&self, status: StatusCode, message: &str) {
        if let Some(monitor) = &self.monitor {
            monitor.provider_attempt_failed(&self.request_id, Some(status.as_u16()), message);
        }
    }
}

#[cfg(test)]
mod tests {
    use llm_access_managed_protocol::monitor::EndpointKind;
    use serde_json::json;

    use super::*;

    #[test]
    fn rpc_totals_do_not_double_count_stream_snapshots_or_hide_missing_usage() {
        let mut tracker = UsageTracker::new(None, "rounds".into());
        let metadata = json!({"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":4,"cachedContentTokenCount":2}});
        tracker.observe(&metadata);
        tracker.observe(&metadata);
        tracker.finish_call();
        tracker.observe(&metadata);
        tracker.observe(&metadata);
        tracker.finish_call();
        assert_eq!(tracker.snapshot().input_tokens, Some(20));
        assert_eq!(tracker.snapshot().output_tokens, Some(8));
        tracker.observe(&json!({"candidates":[]}));
        tracker.finish_call();
        assert_eq!(tracker.snapshot().input_tokens, None);
        assert!(!tracker.snapshot().complete());
    }

    #[tokio::test]
    async fn provider_counts_reach_completion_without_double_counting_cache_or_thoughts() {
        let (monitor, mut completed) = MonitorHandle::with_completion_channel();
        monitor.request_started(
            monitor
                .try_reserve_completion()
                .expect("completion capacity"),
            "usage",
            None,
            EndpointKind::Messages,
        );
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
    fn missing_cache_uses_key_rate_but_reported_zero_stays_zero() {
        let mut estimated =
            UsageTracker::new(None, "estimated".into()).with_cache_hit_rate_bps(Some(8_000));
        estimated.observe(&json!({
            "usageMetadata": {
                "promptTokenCount": 100,
                "candidatesTokenCount": 8,
                "thoughtsTokenCount": 12
            }
        }));
        assert_eq!(estimated.snapshot().messages_counts(), (20, 20, Some(80), Some(0)));
        assert_eq!(estimated.snapshot().responses_usage()["total_tokens"], 120);
        assert_eq!(estimated.snapshot().responses_usage()["estimation"]["cache_read_tokens"], true);

        let mut reported_zero =
            UsageTracker::new(None, "reported-zero".into()).with_cache_hit_rate_bps(Some(8_000));
        reported_zero.observe(&json!({
            "usageMetadata": {
                "promptTokenCount": 100,
                "cachedContentTokenCount": 0,
                "candidatesTokenCount": 8,
                "thoughtsTokenCount": 12
            }
        }));
        assert_eq!(reported_zero.snapshot().messages_counts(), (100, 20, Some(0), Some(0)));
        assert_eq!(
            reported_zero.snapshot().responses_usage()["estimation"]["cache_read_tokens"],
            false
        );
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
