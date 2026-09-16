//! Bounded request-attempt evidence, independent of full body logging.
use serde_json::{json, Value};

use super::{usage_meta::append_routing_diagnostic_event, ProviderUsageMetadata};

pub(super) fn event(meta: &mut ProviderUsageMetadata, mut value: Value) {
    value["elapsed_ms"] = json!(meta.started_at.elapsed().as_millis().min(u64::MAX as u128) as u64);
    append_routing_diagnostic_event(meta, "codex_attempt_events", value);
}
