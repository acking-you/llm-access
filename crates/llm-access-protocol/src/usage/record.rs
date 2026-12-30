//! Storage-only transforms for an authenticated request chain. No matching on
//! timestamps, models, message text, or caller-supplied correlation headers.
use serde::Deserialize;
use serde_json::{json, Value};

use super::UsageEvent;

const MAX_JSON: usize = 4 * 1024 * 1024;
const MAX_ATTEMPTS: usize = 128;
const VERSION: u64 = 2;

#[derive(Deserialize)]
struct Links<'a> {
    #[serde(borrow)]
    special_request_type: Option<&'a str>,
    billing_scope: Option<&'a str>,
    request_owner_id: Option<&'a str>,
    review_sample: Option<bool>,
    #[serde(borrow)]
    kiro_request_chain: Option<Owner<'a>>,
    #[serde(borrow)]
    moderation_fallback: Option<Fallback<'a>>,
}
#[derive(Deserialize)]
struct Owner<'a> {
    request_usage_event_id: &'a str,
}
#[derive(Deserialize)]
struct Fallback<'a> {
    cursor_usage_event_id: Option<&'a str>,
    source_usage_event_id: Option<&'a str>,
}

/// Identify an internal cost from trusted producer fields. Standalone calls,
/// samples and unknown formats stay visible, even with a lookalike ID.
pub fn receipt_owner(event: &UsageEvent) -> Option<&str> {
    let raw = event.routing_diagnostics_json.as_deref()?;
    if raw.len() > MAX_JSON || !raw.contains("\"special_request_type\"") {
        return None;
    }
    let link: Links<'_> = serde_json::from_str(raw).ok()?;
    let owner = match link.special_request_type? {
        "kiro_key_fallback_provider" | "moderation_fallback_provider"
            if link.billing_scope == Some("provider_cost") =>
        {
            let trace = link.moderation_fallback?;
            if trace.cursor_usage_event_id != Some(event.event_id.as_str()) {
                return None;
            }
            match link.kiro_request_chain {
                Some(chain) => chain.request_usage_event_id,
                None => trace.source_usage_event_id?,
            }
        },
        "kiro_thinking_guard_review_provider" if link.billing_scope == Some("provider_cost") => {
            link.request_owner_id?
        },
        "content_review" | "kiro_thinking_guard_review" if link.review_sample != Some(true) => {
            link.request_owner_id?
        },
        _ => return None,
    };
    (!owner.is_empty()
        && owner.len() <= 160
        && owner != event.event_id
        && owner
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':')))
    .then_some(owner)
}

/// The parent is the only request/response capture. Drop child payloads
/// before charging the journal queue, including on independent managed hops.
pub fn prepare_for_queue(event: &mut UsageEvent) {
    if receipt_owner(event).is_some() {
        strip_receipt_bodies(event);
    } else if let Some(raw) = &mut event.routing_diagnostics_json {
        pack(raw);
    }
}

/// Also used by the analytics writer for records from older journal producers.
pub fn strip_receipt_bodies(receipt: &mut UsageEvent) {
    receipt.request_headers_json = "{}".into();
    receipt.full_request_json = None;
    receipt.client_request_body_json = None;
    receipt.upstream_request_body_json = None;
    receipt.last_message_content = None;
    receipt.response_body = None;
    receipt.error_body = None;
    receipt.upstream_request.headers_json = None;
}

// Only gateway-produced fields are shareable. Keep account decisions, actual
// protocol sends, failures, limits and policy outcomes local to each leg.
const SHARED: &[&str] = &[
    "kiro_request_normalization",
    "kiro_route_resolve",
    "kiro_session",
    "kiro_context_compaction",
    "kiro_context_compaction_attempts",
    "kiro_cache_routing",
    "kiro_model_cooldown",
    "kiro_key_route",
    "kiro_reasoning",
    "kiro_runtime_response",
    "kiro_session_history",
    "kiro_stream_progress",
    "kiro_cache_adjustment",
    "fallback_graph",
    "sol_authorized_accounts",
    "liftgate_recovery",
    "liftgate",
    "kiro_thinking_guard",
    "content_review",
    "review_fallback",
    "kiro_primary_failure",
    "moderation_fallback_chain",
    "sol_pool_fallback",
    "client_instruction_normalization",
];

/// Pack equal fields into a single backward reference. Input size and the
/// number of candidates per field are bounded. Existing accounting remains
/// available at its original path without reading any attempts.
pub fn pack(raw: &mut String) {
    if raw.len() > MAX_JSON
        || !raw.contains("\"record_kind\"")
        || !raw.contains("\"request_chain\"")
    {
        return;
    }
    let Ok(mut root) = serde_json::from_str::<Value>(raw) else { return };
    if root["request_chain"]["record_kind"] != "request"
        || !root["request_chain"]["storage_version"].is_null()
    {
        return;
    }
    let Some(mut chain) = root.as_object_mut().and_then(|o| o.remove("request_chain")) else {
        return;
    };
    let Some(legs) = chain.get_mut("attempts").and_then(Value::as_array_mut) else { return };
    if legs.is_empty()
        || legs.len() > MAX_ATTEMPTS
        || legs.iter().any(|a| {
            !a["routing_diagnostics_json"].is_object() || a.get("shared_diagnostics").is_some()
        })
    {
        return;
    }
    for i in 0..legs.len() {
        let (before, rest) = legs.split_at_mut(i);
        let leg = &mut rest[0];
        let Some(detail) = leg
            .get_mut("routing_diagnostics_json")
            .and_then(Value::as_object_mut)
        else {
            return;
        };
        let mut refs = serde_json::Map::new();
        for &name in SHARED {
            let Some(v) = detail.get(name) else { continue };
            if !v.is_object() && !v.is_array() {
                continue;
            }
            // Source 0 = request. Source n = the nth stored attempt, one
            // based. Only refer to an actual field, never another reference.
            let source = if root.get(name) == Some(v) {
                Some(0)
            } else {
                before
                    .iter()
                    .enumerate()
                    .take(4)
                    .find(|(_, item)| item["routing_diagnostics_json"].get(name) == Some(v))
                    .map(|(n, _)| n + 1)
            };
            if let Some(n) = source {
                refs.insert(name.into(), json!(n));
                detail.remove(name);
            }
        }
        if !refs.is_empty() {
            leg["shared_diagnostics"] = Value::Object(refs);
        }
    }
    chain["storage_version"] = json!(VERSION);
    root["request_chain"] = chain;
    let result = root.to_string();
    if result.len() < raw.len() {
        *raw = result
    }
}

/// Restore the legacy detail shape on demand. A corrupt reference cannot
/// overwrite a per-attempt value or expand without a fixed byte ceiling.
pub fn unpack(raw: &mut String) {
    if raw.len() > MAX_JSON || !raw.contains("\"storage_version\"") {
        return;
    }
    let Ok(mut root) = serde_json::from_str::<Value>(raw) else { return };
    if root["request_chain"]["storage_version"] != VERSION
        || root["request_chain"]["record_kind"] != "request"
    {
        return;
    }
    let Some(mut chain) = root.as_object_mut().and_then(|o| o.remove("request_chain")) else {
        return;
    };
    let Some(legs) = chain.get_mut("attempts").and_then(Value::as_array_mut) else { return };
    if legs.len() > MAX_ATTEMPTS {
        return;
    }
    let mut left = MAX_JSON;
    for i in 0..legs.len() {
        let (before, rest) = legs.split_at_mut(i);
        let leg = &mut rest[0];
        let Some(refs) = leg
            .as_object_mut()
            .and_then(|m| m.remove("shared_diagnostics"))
        else {
            continue;
        };
        let Some(refs) = refs.as_object() else { return };
        let Some(detail) = leg
            .get_mut("routing_diagnostics_json")
            .and_then(Value::as_object_mut)
        else {
            return;
        };
        for (key, source) in refs {
            if !SHARED.contains(&key.as_str()) || detail.contains_key(key) {
                return;
            }
            let Some(n) = source.as_u64().and_then(|n| usize::try_from(n).ok()) else { return };
            let value = if n == 0 {
                root.get(key)
            } else {
                before
                    .get(n - 1)
                    .and_then(|leg| leg["routing_diagnostics_json"].get(key))
            };
            let Some(value) = value else { return };
            let Some(remaining) = left.checked_sub(value.to_string().len()) else { return };
            left = remaining;
            detail.insert(key.clone(), value.clone());
        }
    }
    if let Some(object) = chain.as_object_mut() {
        object.remove("storage_version");
    }
    root["request_chain"] = chain;
    *raw = root.to_string();
}

/// Small list projection. It is safe to discard these fields only when a
/// detail row or a durable detail pack is available for the same event.
pub fn list_projection(raw: &str) -> Option<String> {
    if raw.len() > MAX_JSON || !raw.contains("\"record_kind\"") {
        return None;
    }
    let mut root = serde_json::from_str::<Value>(raw).ok()?;
    if root["request_chain"]["record_kind"] != "request" {
        return None;
    }
    let mut chain = root.as_object_mut()?.remove("request_chain")?;
    trim(&mut root);
    let attempts = chain.get_mut("attempts")?.as_array_mut()?;
    if attempts.len() > MAX_ATTEMPTS {
        return None;
    }
    for attempt in attempts {
        let a = attempt.as_object_mut()?;
        a.remove("shared_diagnostics");
        a.remove("upstream_request");
        a.remove("error_message");
        a.remove("retry");
        trim(a.get_mut("routing_diagnostics_json")?);
    }
    if let Some(obj) = chain.as_object_mut() {
        obj.remove("storage_version");
    }
    chain["detail_available"] = json!(true);
    root["request_chain"] = chain;
    Some(root.to_string())
}

fn trim(diagnostics: &mut Value) {
    let Some(map) = diagnostics.as_object_mut() else { return };
    for key in [
        "request_accounting",
        "kiro_session_history",
        "kiro_request_normalization",
        "kiro_route_resolve",
        "kiro_session",
        "kiro_reasoning",
        "kiro_cache_routing",
        "kiro_model_cooldown",
        "kiro_context_compaction_attempts",
        "kiro_stream_progress",
        "kiro_runtime_response",
        "kiro_cache_adjustment",
        "sol_authorized_accounts",
        "fallback_graph",
        "request_chain_previous_failure",
        "client_instruction_normalization",
        "provider_usage_body",
        "kiro_primary_failure",
        "kiro_key_route",
        "kiro_attempts",
    ] {
        map.remove(key);
    }
    for name in ["kiro_thinking_guard", "content_review"] {
        if let Some(review) = map.get_mut(name).and_then(Value::as_object_mut) {
            for key in ["matched_context", "matched_contexts", "review_rationale", "review_message"]
            {
                review.remove(key);
            }
            if let Some(pool) = review.get_mut("review_pool").and_then(Value::as_object_mut) {
                pool.retain(|k, _| {
                    matches!(
                        k.as_str(),
                        "model" | "fallback_reason" | "attempts" | "status_code" | "usage_event_id"
                    )
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stores_shared_fields_once_without_mixing_accounts_or_expanding_invalid_references() {
        let large = json!({"events":["opaque".repeat(1024)]});
        let source = json!({"kiro_request_normalization":large,"request_accounting":{"key":{"key_id":"a"}},
        "request_chain":{"record_kind":"request","attempts":[
         {"id":"a","routing_diagnostics_json":{"kiro_request_normalization":large,"kiro_session":{"tag":"one"},"protocol_attempts":[{"account_name":"one"}]}},
         {"id":"b","routing_diagnostics_json":{"kiro_request_normalization":large,"kiro_session":{"tag":"one"},"protocol_attempts":[{"account_name":"two"}]}},
         {"id":"c","routing_diagnostics_json":{"kiro_session":{"tag":"other"}}}
        ]}});
        let mut s = source.to_string();
        let len = s.len();
        pack(&mut s);
        assert!(s.len() * 2 < len);
        let copy = s.clone();
        pack(&mut s);
        assert_eq!(s, copy);
        let list = list_projection(&s).expect("valid test data");
        assert!(!list.contains("opaque") && list.contains("account_name") && list.contains("two"));
        unpack(&mut s);
        assert_eq!(serde_json::from_str::<Value>(&s).expect("valid test data"), source);
        let mut corrupt = serde_json::from_str::<Value>(&copy).expect("valid test data");
        corrupt["request_chain"]["attempts"][0]["shared_diagnostics"] = json!({"kiro_session":999});
        let mut s = corrupt.to_string();
        unpack(&mut s);
        assert_eq!(s, corrupt.to_string());
    }

    #[test]
    fn strip_internal_bodies_before_journaling_only_for_bound_receipts() {
        let mut event = UsageEvent {
            event_id: "child".into(),
            account_name: Some("actor".into()),
            output_tokens: 16,
            response_body: Some("x".repeat(512 * 1024)),
            request_headers_json: r#"{"x-test":"private"}"#.into(),
            error_body: Some("error payload".into()),
            ..Default::default()
        };
        prepare_for_queue(&mut event);
        assert!(event.response_body.is_some());
        event.routing_diagnostics_json = Some(
            json!({
                "special_request_type":"content_review","request_owner_id":"request",
                "review_completed":true,"review_action":"allow"
            })
            .to_string(),
        );
        prepare_for_queue(&mut event);
        assert!(event.response_body.is_none() && event.error_body.is_none());
        assert_eq!(event.request_headers_json, "{}");
        assert_eq!(event.output_tokens, 16);
        assert_eq!(event.account_name.as_deref(), Some("actor"));
        assert_eq!(receipt_owner(&event), Some("request"));
    }

    #[test]
    fn memory_guards_leave_large_or_untrusted_chains_readable() {
        let mut root = json!({
            "request_chain":{"record_kind":"request","attempts":
                vec![json!({"routing_diagnostics_json":{"kiro_session":{"ref":"one"}}});MAX_ATTEMPTS + 1]}
        });
        for large in [false, true] {
            if large {
                root["request_chain"]["attempts"] = json!([]);
                root["oversized"] = json!("x".repeat(MAX_JSON));
            }
            let original = root.to_string();
            let mut record = original.clone();
            pack(&mut record);
            assert_eq!(original.len(), record.len());
            assert!(list_projection(&record).is_none());
        }
    }

    #[test]
    fn membership_requires_a_distinct_trusted_owner() {
        let mut event = UsageEvent {
            event_id: "leaf".into(),
            ..Default::default()
        };
        for invalid in [
            json!({"request_owner_id":"root"}),
            json!({"special_request_type":"content_review","request_owner_id":"leaf"}),
            json!({"special_request_type":"content_review","request_owner_id":"root","review_sample":true}),
            json!({"special_request_type":"kiro_key_fallback_provider","billing_scope":"provider_cost","moderation_fallback":{"cursor_usage_event_id":"wrong","source_usage_event_id":"root"}}),
        ] {
            event.routing_diagnostics_json = Some(invalid.to_string());
            assert_eq!(receipt_owner(&event), None);
        }
        event.routing_diagnostics_json=Some(json!({"special_request_type":"kiro_key_fallback_provider","billing_scope":"provider_cost","kiro_request_chain":{"request_usage_event_id":"root"},"moderation_fallback":{"cursor_usage_event_id":"leaf","source_usage_event_id":"step2"}}).to_string());
        assert_eq!(receipt_owner(&event), Some("root"));
    }
}
