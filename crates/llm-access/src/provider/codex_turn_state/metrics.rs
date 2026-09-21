//! Bounded, process-local feedback for selecting the last-resort ticket.

use std::{
    cmp::Reverse,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, OnceLock,
    },
    time::Instant,
};

use axum::http::StatusCode;
use parking_lot::Mutex;
use serde::Serialize;
use serde_json::Value;

use crate::provider::ProviderUsageMetadata;

#[derive(Debug, Default)]
pub(super) struct TicketMetrics {
    successes: u64,
    failures: u64,
    first_output_samples: u64,
    first_output_total_ms: u128,
}

#[derive(Serialize)]
pub(crate) struct TicketMetricsView {
    pub successes: u64,
    pub failures: u64,
    pub first_output_samples: u64,
    pub average_first_output_ms: Option<u64>,
}

impl TicketMetrics {
    pub(super) fn record(&mut self, success: bool, first_output_ms: Option<u64>) {
        if success {
            self.successes = self.successes.saturating_add(1);
            if let Some(ms) = first_output_ms {
                // At most u64::MAX samples of at most u64::MAX milliseconds:
                // their exact sum fits u128. Freeze both when the count fills.
                if self.first_output_samples < u64::MAX {
                    self.first_output_samples += 1;
                    self.first_output_total_ms += u128::from(ms);
                }
            }
        } else {
            self.failures = self.failures.saturating_add(1);
        }
    }

    fn average_first_output_ms(&self) -> Option<u64> {
        (self.first_output_samples != 0)
            .then(|| (self.first_output_total_ms / u128::from(self.first_output_samples)) as u64)
    }

    pub(super) fn rank(&self) -> (u64, Reverse<u64>) {
        // A 1-success/1-failure prior avoids treating one lucky response as
        // perfect evidence, and gives untested tickets a neutral score.
        let successes = u128::from(self.successes) + 1;
        let attempts = u128::from(self.successes) + u128::from(self.failures) + 2;
        let success_ppm = (successes * 1_000_000 / attempts) as u64;
        (success_ppm, Reverse(self.average_first_output_ms().unwrap_or(u64::MAX)))
    }

    pub(super) fn view(&self) -> TicketMetricsView {
        TicketMetricsView {
            successes: self.successes,
            failures: self.failures,
            first_output_samples: self.first_output_samples,
            average_first_output_ms: self.average_first_output_ms(),
        }
    }
}

/// Metadata clones share one attempt: retries/finalizers cannot double-count.
/// The stats belong to the immutable ticket, so late feedback cannot affect a
/// replacement ticket or another credential/egress partition.
#[derive(Debug)]
pub(crate) struct RequestMetrics {
    metrics: Arc<Mutex<TicketMetrics>>,
    started_at: Instant,
    first_output_ms: OnceLock<u64>,
    completed: AtomicBool,
    recorded: OnceLock<()>,
}

impl RequestMetrics {
    pub(super) fn new(metrics: Arc<Mutex<TicketMetrics>>) -> Self {
        Self {
            metrics,
            started_at: Instant::now(),
            first_output_ms: OnceLock::new(),
            completed: AtomicBool::new(false),
            recorded: OnceLock::new(),
        }
    }

    pub(super) fn observe(&self, value: &Value, completed: bool) {
        if self.first_output_ms.get().is_none()
            && matches!(
                value["type"].as_str(),
                Some(
                    "response.output_text.delta"
                        | "response.reasoning_text.delta"
                        | "response.reasoning_summary_text.delta"
                        | "response.function_call_arguments.delta"
                )
            )
            && value["delta"]
                .as_str()
                .is_some_and(|delta| !delta.is_empty())
        {
            // Metadata, heartbeats, and empty deltas are not a first token.
            self.first_output_ms.get_or_init(|| {
                self.started_at
                    .elapsed()
                    .as_millis()
                    .min(u128::from(u64::MAX)) as u64
            });
        }
        if completed {
            self.mark_completed();
        }
    }

    pub(crate) fn mark_completed(&self) {
        self.completed.store(true, Ordering::Release);
    }

    pub(crate) fn needs_first_output(&self) -> bool {
        self.first_output_ms.get().is_none()
    }

    pub(crate) fn cancel(&self) {
        self.recorded.get_or_init(|| ());
    }

    pub(crate) fn failure(&self) {
        self.recorded
            .get_or_init(|| self.metrics.lock().record(false, None));
    }

    pub(crate) fn finish(&self, status: StatusCode, meta: &ProviderUsageMetadata) {
        self.recorded.get_or_init(|| {
            // A caller cancellation is neither evidence of ticket success nor
            // failure. Incomplete upstream streams still count as failures.
            if status.as_u16() == 499 || meta.downstream_disconnect == Some(true) {
                return;
            }
            let success = status.is_success()
                && self.completed.load(Ordering::Acquire)
                && meta.error_message.is_none()
                && meta.stream_completed_cleanly != Some(false);
            self.metrics
                .lock()
                .record(success, self.first_output_ms.get().copied());
        });
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn arithmetic_stays_exact_at_counter_and_latency_limits() {
        let mut metrics = TicketMetrics::default();
        metrics.record(true, Some(u64::MAX));
        metrics.record(true, Some(u64::MAX - 2));
        assert_eq!(metrics.average_first_output_ms(), Some(u64::MAX - 1));
        metrics.successes = u64::MAX;
        metrics.failures = u64::MAX;
        metrics.first_output_samples = u64::MAX - 1;
        metrics.first_output_total_ms = u128::from(u64::MAX - 1) * u128::from(u64::MAX);
        metrics.record(true, Some(u64::MAX));
        metrics.record(true, Some(0));
        metrics.record(false, None);
        assert_eq!(metrics.successes, u64::MAX);
        assert_eq!(metrics.failures, u64::MAX);
        assert_eq!(metrics.first_output_samples, u64::MAX);
        assert_eq!(metrics.average_first_output_ms(), Some(u64::MAX));
        assert_eq!(metrics.rank().0, 500_000);
    }

    #[test]
    fn ranking_prefers_reliability_then_latency_and_keeps_untested_neutral() {
        let mut fast = TicketMetrics::default();
        let mut reliable = TicketMetrics::default();
        fast.record(true, Some(10));
        for _ in 0..3 {
            reliable.record(true, Some(100));
        }
        assert!(reliable.rank() > fast.rank());
        for _ in 0..2 {
            fast.record(true, Some(10));
        }
        assert!(fast.rank() > reliable.rank());
        let mut failed = TicketMetrics::default();
        failed.record(false, None);
        assert!(TicketMetrics::default().rank() > failed.rank());
        let mut proven = TicketMetrics::default();
        proven.record(true, None);
        assert!(proven.rank() > TicketMetrics::default().rank());
        assert!(std::mem::size_of::<TicketMetrics>() <= 48);
    }

    #[test]
    fn only_completed_attempts_contribute_first_output_samples() {
        let shared = Arc::new(Mutex::new(TicketMetrics::default()));
        let mut attempt = RequestMetrics::new(shared.clone());
        attempt.started_at -= std::time::Duration::from_millis(25);
        for value in [
            json!({"type":"response.created"}),
            json!({"type":"response.metadata"}),
            json!({"type":"response.output_text.delta","delta":""}),
        ] {
            attempt.observe(&value, false);
        }
        assert!(attempt.first_output_ms.get().is_none());
        attempt.observe(&json!({"type":"response.reasoning_text.delta","delta":"thinking"}), false);
        let first = *attempt.first_output_ms.get().expect("first output");
        assert!(first >= 25);
        attempt.observe(&json!({"type":"response.output_text.delta","delta":"answer"}), false);
        assert_eq!(attempt.first_output_ms.get(), Some(&first));
        let meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
        attempt.mark_completed();
        attempt.finish(StatusCode::OK, &meta);
        attempt.failure();
        assert_eq!(shared.lock().view().successes, 1);
        assert_eq!(shared.lock().view().failures, 0);
        assert_eq!(shared.lock().view().average_first_output_ms, Some(first));

        let failed = RequestMetrics::new(shared.clone());
        failed
            .observe(&json!({"type":"response.function_call_arguments.delta","delta":"{"}), false);
        failed.finish(StatusCode::OK, &meta); // HTTP 200 without response.completed.
        let cancelled = RequestMetrics::new(shared.clone());
        cancelled.mark_completed();
        let mut disconnected = meta.clone();
        disconnected.downstream_disconnect = Some(true);
        cancelled.finish(StatusCode::OK, &disconnected);
        cancelled.finish(StatusCode::BAD_GATEWAY, &meta);
        let cancelled = RequestMetrics::new(shared.clone());
        cancelled.finish(StatusCode::from_u16(499).expect("client cancellation status"), &meta);
        let incomplete = RequestMetrics::new(shared.clone());
        incomplete.mark_completed();
        let mut broken = meta.clone();
        broken.stream_completed_cleanly = Some(false);
        incomplete.finish(StatusCode::OK, &broken);
        let stats = shared.lock().view();
        assert_eq!((stats.successes, stats.failures, stats.first_output_samples), (1, 2, 1));
    }

    #[test]
    fn concurrent_finalizers_and_requests_do_not_lose_or_duplicate_counts() {
        let shared = Arc::new(Mutex::new(TicketMetrics::default()));
        let attempt = Arc::new(RequestMetrics::new(shared.clone()));
        attempt.mark_completed();
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let shared = shared.clone();
                let attempt = attempt.clone();
                scope.spawn(move || {
                    let meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
                    attempt.finish(StatusCode::OK, &meta);
                    for _ in 0..32 {
                        let request = RequestMetrics::new(shared.clone());
                        request.failure();
                        request.finish(StatusCode::BAD_GATEWAY, &meta);
                    }
                });
            }
        });
        let stats = shared.lock().view();
        assert_eq!((stats.successes, stats.failures), (1, 256));
        assert_eq!(stats.first_output_samples, 0);
    }
}
