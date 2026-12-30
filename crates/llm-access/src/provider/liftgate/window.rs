//! Passive backoff for the one protected Claude Code service. A request
//! cannot set this state. Only the loopback client's own 429 is evidence.
use std::time::Duration;

use axum::http::{header, HeaderMap, StatusCode};
use parking_lot::Mutex;
use serde_json::{json, Value};
use tokio::time::Instant;

#[derive(Default)]
pub(super) struct Window(Mutex<Option<Until>>);

#[derive(Clone, Copy)]
struct Until {
    deadline: Instant,
    reset_ms: i64,
    window: Option<&'static str>,
}

impl Window {
    pub(super) fn observe(&self, status: StatusCode, headers: &HeaderMap) -> Option<Value> {
        if status != StatusCode::TOO_MANY_REQUESTS {
            return None;
        }
        // Only an explicit, bounded delay is allowed to hold the service
        // for a whole window. A generic 429 is a short backoff, not proof
        // of a spent subscription.
        let single = |name: &str| {
            let mut fields = headers.get_all(name).iter();
            let value = fields.next()?.to_str().ok()?;
            fields.next().is_none().then_some(value)
        };
        let seconds = single(header::RETRY_AFTER.as_str())
            .and_then(|v| v.parse::<u32>().ok())
            .filter(|v| (1..=604_860).contains(v));
        let window = match (single("x-lg-quota-window"), seconds) {
            (Some("five_hour"), Some(s)) if s <= 18_060 => Some("five_hour"),
            (Some("seven_day"), Some(_)) => Some("seven_day"),
            _ => None,
        };
        // A generic throttle or ambiguous header must not become a multi-hour
        // outage for every key using this node. Liftgate still enforces its
        // own limit if the next local attempt is too early.
        let delay = seconds.map_or(20, |s| if window.is_some() { s } else { s.min(60) });
        let next = Until {
            deadline: Instant::now() + Duration::from_secs(delay.into()),
            reset_ms: chrono::Utc::now().timestamp_millis() + i64::from(delay) * 1000,
            window,
        };
        let mut slot = self.0.lock();
        // A concurrent error without a reset cannot erase the real one.
        if slot.is_none_or(|previous| {
            previous.deadline <= Instant::now()
                || next.window.is_some()
                    && (previous.window.is_none() || next.deadline > previous.deadline)
        }) {
            *slot = Some(next);
        }
        drop(slot);
        self.report()
    }

    fn snapshot(&self) -> Option<(Until, u64)> {
        let until = (*self.0.lock())?;
        let left = until.deadline.checked_duration_since(Instant::now())?;
        if left.is_zero() {
            return None;
        }
        Some((until, (left.as_millis() as u64).max(1)))
    }

    pub(super) fn remaining(&self) -> Option<(&'static str, u64, i64)> {
        let (until, ms) = self.snapshot()?;
        Some((until.reason(), ms, until.reset_ms))
    }

    pub(super) fn report(&self) -> Option<Value> {
        let (until, retry_after_ms) = self.snapshot()?;
        Some(
            json!({"reason":until.reason(), "window":until.window, "retry_after_ms":retry_after_ms, "reset_ms":until.reset_ms}),
        )
    }
}

impl Until {
    fn reason(&self) -> &'static str {
        if self.window.is_some() {
            "liftgate_quota_window"
        } else {
            "liftgate_upstream_429"
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn only_a_bounded_429_controls_the_service_until_reset() {
        let window = Window::default();
        let mut headers = HeaderMap::new();
        headers.insert(header::RETRY_AFTER, header::HeaderValue::from_static("18000"));
        headers.insert("x-lg-quota-window", header::HeaderValue::from_static("five_hour"));
        assert!(window.observe(StatusCode::BAD_GATEWAY, &headers).is_none());
        assert!(window
            .observe(StatusCode::TOO_MANY_REQUESTS, &headers)
            .is_some());
        tokio::time::advance(Duration::from_secs(17_998)).await;
        headers.clear();
        let _ = window.observe(StatusCode::TOO_MANY_REQUESTS, &headers);
        assert!(matches!(window.remaining(), Some(("liftgate_quota_window", 2000, _))));
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(window.remaining().is_none());
        headers.insert(header::RETRY_AFTER, header::HeaderValue::from_static("99999999"));
        let _ = window.observe(StatusCode::TOO_MANY_REQUESTS, &headers);
        assert!(matches!(window.remaining(), Some(("liftgate_upstream_429", 20000, _))));
        headers.insert("x-lg-quota-window", header::HeaderValue::from_static("seven_day"));
        headers.insert(header::RETRY_AFTER, header::HeaderValue::from_static("86400"));
        let report = window
            .observe(StatusCode::TOO_MANY_REQUESTS, &headers)
            .expect("weekly quota");
        assert_eq!(report["window"], "seven_day");
        tokio::time::advance(Duration::from_secs(86_400)).await;
        assert!(window.remaining().is_none());
        headers.append("x-lg-quota-window", header::HeaderValue::from_static("five_hour"));
        let untyped = window
            .observe(StatusCode::TOO_MANY_REQUESTS, &headers)
            .expect("backoff");
        assert_eq!(untyped["reason"], "liftgate_upstream_429");
        assert_eq!(untyped["retry_after_ms"], 60_000);
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(window.remaining().is_none());
        headers.insert("x-lg-quota-window", header::HeaderValue::from_static("five_hour"));
        headers.append(header::RETRY_AFTER, header::HeaderValue::from_static("100"));
        let ambiguous = window
            .observe(StatusCode::TOO_MANY_REQUESTS, &headers)
            .expect("backoff");
        assert_eq!(ambiguous["reason"], "liftgate_upstream_429");
        assert_eq!(ambiguous["retry_after_ms"], 20_000);
    }
}
