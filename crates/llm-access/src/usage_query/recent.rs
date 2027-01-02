//! The producer closes its current journal after up to five minutes. Keep
//! only completed refusal summaries available to the private inspector until
//! the analytics worker catches up. Never insert a second accounting event.
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use axum::body::Bytes;
use llm_access_core::usage::UsageEvent;
use parking_lot::Mutex;
use serde::Serialize;

use super::AdminUsageEventView;

const LIFETIME: Duration = Duration::from_secs(600);
const MAX_BYTES: usize = 4 * 1024 * 1024;
const MAX_RECORDS: usize = 128;
const MAX_RECORD_BYTES: usize = 256 * 1024;

#[derive(Default)]
pub(crate) struct RecentRefusals(Mutex<VecDeque<Entry>>);

pub(crate) struct Entry {
    id: String,
    at: Instant,
    bytes: Bytes,
}

#[derive(Serialize)]
struct Snapshot {
    #[serde(flatten)]
    summary: AdminUsageEventView,
    recent_refusal_snapshot: bool,
    payload_deferred: bool,
}

impl RecentRefusals {
    pub(crate) fn prepare(event: &UsageEvent) -> Option<Entry> {
        let diagnostics = event.routing_diagnostics_json.as_deref()?;
        if diagnostics.len() > MAX_RECORD_BYTES
            || !diagnostics.contains("\"kiro_refusal_guard\"")
            || event.event_id.len() > 128
        {
            return None;
        }
        // Same public projection as an indexed request, without headers,
        // query parameters, client addresses or message/body fields.
        let mut summary = AdminUsageEventView::from(event);
        summary.last_message_content = None;
        summary.client_ip.clear();
        summary.ip_region.clear();
        summary.error_message = None;
        summary.request_url.clone_from(&summary.endpoint);
        let bytes = serde_json::to_vec(&Snapshot {
            summary,
            recent_refusal_snapshot: true,
            payload_deferred: true,
        })
        .ok()?;
        (bytes.len() <= MAX_RECORD_BYTES).then(|| Entry {
            id: event.event_id.clone(),
            at: Instant::now(),
            bytes: Bytes::from(bytes),
        })
    }

    pub(crate) fn publish(&self, item: Entry) {
        let mut queue = self.0.lock();
        queue.retain(|row| row.at.elapsed() < LIFETIME && row.id != item.id);
        let mut size = item.bytes.len() + queue.iter().map(|row| row.bytes.len()).sum::<usize>();
        while queue.len() >= MAX_RECORDS || size > MAX_BYTES {
            let Some(old) = queue.pop_front() else { return };
            size -= old.bytes.len();
        }
        queue.push_back(item);
    }

    pub(crate) fn read(&self, id: &str) -> Option<Bytes> {
        let mut queue = self.0.lock();
        queue.retain(|row| row.at.elapsed() < LIFETIME);
        queue
            .iter()
            .rev()
            .find(|row| row.id == id)
            .map(|row| row.bytes.clone())
    }
}
