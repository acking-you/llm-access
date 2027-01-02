//! Private, bounded projection spanning admission through journal ingestion.
//! No writer lease, request body, header, raw error or billing write is held
//! by this index. An indexed row always supersedes the same live ID.
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    body::Bytes,
    extract::Query,
    http::{header, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use llm_access_core::{store::UsageEventQuery, usage::UsageEvent};
use parking_lot::Mutex;
use serde::Serialize;
use serde_json::Value;

use super::{normalize_usage_query, AdminUsageEventView, ListUsageEventsRequest};

const LIFETIME: Duration = Duration::from_secs(600);
// Long streams are removed by their owner on drop. Their separate expiry
// prevents an active request from hiding the expiry of later completions.
const ACTIVE_LIFETIME: Duration = Duration::from_secs(2 * 60 * 60);
const MAX_BYTES: usize = 24 * 1024 * 1024;
const MAX_RECORDS: usize = 2048;
const MAX_RECORD_BYTES: usize = 128 * 1024;
const PAGE_BYTES: usize = 1024 * 1024;

pub(crate) struct RecentUsage {
    book: Mutex<Book>,
    responses: Arc<tokio::sync::Semaphore>,
}

impl Default for RecentUsage {
    fn default() -> Self {
        Self {
            book: Mutex::default(),
            responses: Arc::new(tokio::sync::Semaphore::new(3)),
        }
    }
}

struct Book {
    epoch: uuid::Uuid,
    version: u64,
    by_id: HashMap<String, u64>,
    rows: BTreeMap<u64, Entry>,
    expiry: BTreeSet<(Instant, u64)>,
    bytes: usize,
}

impl Default for Book {
    fn default() -> Self {
        Self {
            epoch: uuid::Uuid::new_v4(),
            version: 0,
            by_id: HashMap::new(),
            rows: BTreeMap::new(),
            expiry: BTreeSet::new(),
            bytes: 0,
        }
    }
}

pub(crate) struct Entry {
    id: String,
    at: Instant,
    bytes: Bytes,
    running: bool,
    provider: String,
    key_id: String,
    model: Option<String>,
    account: Option<String>,
    endpoint: String,
    created: i64,
    status: i32,
    harness: String,
    signature: Option<String>,
    review: bool,
}

impl Entry {
    fn expires(&self) -> Instant {
        self.at + if self.running { ACTIVE_LIFETIME } else { LIFETIME }
    }

    fn matches(&self, q: &UsageEventQuery) -> bool {
        q.key_id.as_ref().is_none_or(|v| v == &self.key_id)
            && q.provider_type.as_ref().is_none_or(|v| v == &self.provider)
            && q.model
                .as_ref()
                .is_none_or(|v| Some(v) == self.model.as_ref())
            && q.account_name
                .as_ref()
                .is_none_or(|v| Some(v) == self.account.as_ref())
            && q.endpoint.as_ref().is_none_or(|v| v == &self.endpoint)
            && q.start_ms.is_none_or(|start| self.created >= start)
            && q.end_ms.is_none_or(|end| self.created < end)
            && q.status_code
                .is_none_or(|code| !self.running && code == self.status)
            && q.status_kind.is_none_or(|kind| {
                !self.running && (kind.as_query_value() == "ok") == (self.status == 200)
            })
            && (!q.review_routes || self.review)
            && q.harness.as_ref().is_none_or(|f| {
                f.id() == self.harness
                    && f.signature()
                        .is_none_or(|s| self.signature.as_deref() == Some(s))
            })
    }

    fn size(&self) -> usize {
        // Account for cloned filter keys as well as the serialized summary.
        self.bytes.len()
            + self.id.len() * 2
            + self.key_id.len()
            + self.provider.len()
            + self.endpoint.len()
            + self.harness.len()
            + self.model.as_ref().map_or(0, String::len)
            + self.account.as_ref().map_or(0, String::len)
            + self.signature.as_ref().map_or(0, String::len)
            + std::mem::size_of::<Self>()
    }
}

impl Book {
    fn remove(&mut self, seq: u64) {
        if let Some(row) = self.rows.remove(&seq) {
            self.expiry.remove(&(row.expires(), seq));
            self.by_id.remove(&row.id);
            self.bytes -= row.size();
            self.version = self.version.wrapping_add(1);
        }
    }

    fn prune(&mut self, extra: usize) {
        let now = Instant::now();
        while let Some(&(until, seq)) = self.expiry.first() {
            if until > now
                && self.bytes + extra <= MAX_BYTES
                && (extra == 0 || self.rows.len() < MAX_RECORDS)
            {
                break;
            }
            self.remove(seq);
        }
    }
}

#[derive(Serialize)]
struct Snapshot {
    #[serde(flatten)]
    summary: AdminUsageEventView,
    recent_refusal_snapshot: bool,
    live_snapshot: bool,
    live_state: &'static str,
    payload_deferred: bool,
    live_summary_only: bool,
}

fn brief(value: &mut Value) {
    let Some(root) = value.as_object_mut() else {
        *value = Value::Null;
        return;
    };
    root.retain(|field, _| {
        matches!(
            field.as_str(),
            "kiro_session"
                | "kiro_key_route"
                | "fallback_graph"
                | "kiro_refusal_guard"
                | "session_priority"
                | "request_chain"
                | "harness"
                | "kiro_tool_catalog"
                | "kiro_tool_policy"
                | "liftgate"
                | "liftgate_admission"
                | "liftgate_recovery"
                | "liftgate_affinity"
                | "liftgate_failure"
                | "sol_pool_fallback"
                | "upstream_protocol"
                | "protocol_attempts"
                | "protocol_attempts_omitted"
                | "special_request_type"
                | "moderation_fallback"
                | "review_dispatch"
                | "review_fallback"
                | "content_review"
                | "content_screening"
                | "kiro_runtime_response"
                | "pool_retry"
        )
    });
    // These envelopes can also carry human-readable reasons. Keep only
    // classification and routing metadata for the unindexed copy.
    for (key, fields) in [
        (
            "content_review",
            &["review_action", "review_id", "model", "status", "triggered", "allowed", "blocked"][..],
        ),
        ("content_screening", &["state", "review_confirmed", "triggered"][..]),
        (
            "moderation_fallback",
            &[
                "attempted",
                "trigger",
                "target_model",
                "configured_model",
                "target_provider",
                "review_id",
            ][..],
        ),
        (
            "kiro_refusal_guard",
            &[
                "action",
                "saved",
                "window_ms",
                "sample",
                "prior",
                "history_match",
                "sent",
                "fallback_eligible",
            ][..],
        ),
        (
            "kiro_session",
            &["source", "reused", "conversation_hash", "account_name", "state", "reason"][..],
        ),
        ("kiro_key_route", &["mode", "trigger", "gateway_moderation"][..]),
        (
            "session_priority",
            &[
                "priority",
                "node",
                "reason",
                "completed_node",
                "age_ms",
                "source_usage_id",
                "resumed_chain",
                "excluded",
                "status_code",
                "cache_degraded",
            ][..],
        ),
        ("liftgate_failure", &["reason", "status_code", "sent"][..]),
        ("kiro_runtime_response", &["first_kiro_frame_ms"][..]),
    ] {
        if let Some(obj) = root.get_mut(key).and_then(Value::as_object_mut) {
            obj.retain(|k, _| fields.contains(&k.as_str()));
        }
    }
    if let Some(chain) = root.get_mut("request_chain").and_then(Value::as_object_mut) {
        chain.retain(|k, _| {
            matches!(
                k.as_str(),
                "chain_id"
                    | "request_usage_event_id"
                    | "record_kind"
                    | "complete"
                    | "attempt_count"
                    | "attempts"
            )
        });
        if let Some(attempts) = chain.get_mut("attempts").and_then(Value::as_array_mut) {
            for attempt in attempts {
                if let Some(row) = attempt.as_object_mut() {
                    row.retain(|k, _| {
                        matches!(
                            k.as_str(),
                            "id" | "attempt"
                                | "status_code"
                                | "model"
                                | "mapped_model"
                                | "provider_type"
                                | "account_name"
                                | "upstream_protocol"
                                | "latency_ms"
                                | "error_class"
                                | "usage_missing"
                                | "input_cached_tokens"
                                | "input_uncached_tokens"
                                | "output_tokens"
                                | "billable_tokens"
                                | "credit_usage"
                                | "credit_usage_missing"
                                | "stream_completed_cleanly"
                                | "routing_diagnostics_json"
                        )
                    });
                    if let Some(detail) = row.get_mut("routing_diagnostics_json") {
                        if let Some(child) = detail.as_object_mut() {
                            child.remove("request_chain");
                        }
                        brief(detail);
                    }
                }
            }
        }
    }
}

fn prepare_entry(event: &UsageEvent, running: bool) -> Option<Entry> {
    if event.event_id.is_empty() || event.event_id.len() > 128 {
        return None;
    }
    let mut summary = AdminUsageEventView::project(event, true);
    let raw = event.routing_diagnostics_json.as_deref().unwrap_or("");
    let mut data = (raw.len() <= 256 * 1024)
        .then(|| serde_json::from_str::<Value>(raw).ok())
        .flatten()
        .unwrap_or_default();
    let refusal = data["kiro_refusal_guard"].is_object();
    let review = data["review_fallback"]["trigger"] == "content_review"
        || (summary.status_code == 403
            && (summary.session_blocked
                || summary.error_class.as_deref() == Some("moderation_content_blocked")
                || (data["content_review"]["review_action"] == "block"
                    && data["special_request_type"] != "content_review")));
    let harness = data["harness"]["id"]
        .as_str()
        .unwrap_or("legacy")
        .to_owned();
    let signature = data["harness"]["signature"].as_str().map(str::to_owned);
    brief(&mut data);
    if data.is_object() {
        summary.routing_diagnostics_json = Some(data.to_string());
    }
    let mut snapshot = Snapshot {
        summary,
        recent_refusal_snapshot: refusal,
        live_snapshot: true,
        live_state: if running { "running" } else { "completed" },
        payload_deferred: true,
        live_summary_only: !data.is_object(),
    };
    let mut bytes = serde_json::to_vec(&snapshot).ok()?;
    if bytes.len() > MAX_RECORD_BYTES
        && data
            .as_object_mut()
            .and_then(|v| v.remove("kiro_tool_catalog"))
            .is_some()
    {
        snapshot.summary.routing_diagnostics_json = Some(data.to_string());
        bytes = serde_json::to_vec(&snapshot).ok()?;
    }
    if bytes.len() > MAX_RECORD_BYTES {
        snapshot.summary.routing_diagnostics_json = None;
        snapshot.live_summary_only = true;
        bytes = serde_json::to_vec(&snapshot).ok()?;
    }
    let s = snapshot.summary;
    (bytes.len() <= MAX_RECORD_BYTES).then(|| Entry {
        id: s.id,
        at: Instant::now(),
        bytes: Bytes::from(bytes),
        running,
        provider: s.provider_type,
        key_id: s.key_id,
        model: s.model,
        account: s.account_name,
        endpoint: s.endpoint,
        created: s.created_at,
        status: s.status_code,
        harness,
        signature,
        review,
    })
}

impl RecentUsage {
    pub(crate) fn prepare(event: &UsageEvent) -> Option<Entry> {
        prepare_entry(event, false)
    }
    pub(crate) fn running(event: &UsageEvent) -> Option<Entry> {
        prepare_entry(event, true)
    }

    pub(crate) fn publish(&self, mut item: Entry) {
        let mut book = self.book.lock();
        if let Some(&seq) = book.by_id.get(&item.id) {
            if item.running && !book.rows[&seq].running {
                return;
            }
            book.remove(seq);
        }
        item.at = Instant::now();
        let size = item.size();
        book.prune(size);
        book.version = book.version.wrapping_add(1);
        let seq = book.version;
        book.bytes += size;
        book.expiry.insert((item.expires(), seq));
        book.by_id.insert(item.id.clone(), seq);
        book.rows.insert(seq, item);
    }

    pub(crate) fn remove_running(&self, id: &str) {
        let mut book = self.book.lock();
        if let Some(seq) = book
            .by_id
            .get(id)
            .copied()
            .filter(|seq| book.rows[seq].running)
        {
            book.remove(seq);
        }
    }

    pub(crate) fn read(&self, id: &str) -> Option<Bytes> {
        let mut book = self.book.lock();
        book.prune(0);
        Some(book.rows.get(book.by_id.get(id)?)?.bytes.clone())
    }

    // Same authenticated route and filters as durable Usage. Never contact
    // DuckDB or the quota endpoint on a live tick.
    pub(crate) fn gate(&self, uri: &Uri) -> Option<&Arc<tokio::sync::Semaphore>> {
        url::form_urlencoded::parse(uri.query()?.as_bytes())
            .any(|(k, v)| k == "view" && v == "live")
            .then_some(&self.responses)
    }

    pub(crate) fn page(&self, uri: &Uri) -> Response {
        let mut params = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes());
        let since = params.find_map(|(k, v)| (k == "since").then_some(v));
        let query = Query::<ListUsageEventsRequest>::try_from_uri(uri)
            .map_err(|_| "Invalid live Usage query")
            .and_then(|Query(req)| normalize_usage_query(req, None));
        let q = match query {
            Ok(q) => q,
            Err(reason) => return (StatusCode::BAD_REQUEST, reason).into_response(),
        };
        let (version, unchanged, rows, more) = {
            let mut book = self.book.lock();
            book.prune(0);
            let version = format!("{}-{}", book.epoch.simple(), book.version);
            let unchanged = since.as_deref() == Some(&version);
            let mut rows = Vec::new();
            let mut more = false;
            if !unchanged && q.source.includes_hot() && q.offset == 0 {
                let mut matching: Vec<_> = book
                    .rows
                    .iter()
                    .rev()
                    .filter(|(_, e)| e.matches(&q))
                    .collect();
                matching.sort_unstable_by_key(|(seq, e)| {
                    std::cmp::Reverse((e.running, e.created, **seq))
                });
                let mut size = 0;
                for (_, entry) in matching {
                    if rows.len() >= q.limit.min(50) || size + entry.bytes.len() > PAGE_BYTES {
                        more = true;
                        break;
                    }
                    rows.push(entry.bytes.clone());
                    size += entry.bytes.len();
                }
            }
            (version, unchanged, rows, more)
        };
        // Each row was serialized once on publication. Only clone its Bytes
        // inside the lock and assemble the bounded response after unlocking.
        let mut payload =
            format!(r#"{{"version":"{version}","unchanged":{unchanged},"more":{more},"events":["#)
                .into_bytes();
        for (i, row) in rows.iter().enumerate() {
            if i > 0 {
                payload.push(b',');
            }
            payload.extend_from_slice(row);
        }
        payload.extend_from_slice(b"]}");
        (
            [
                (header::CONTENT_TYPE, "application/json"),
                (header::CACHE_CONTROL, "private, no-store"),
            ],
            payload,
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use axum::body::to_bytes;
    use serde_json::json;

    use super::*;

    fn event(id: &str) -> UsageEvent {
        UsageEvent {
            event_id:id.into(), key_id:"key-only".into(), account_name:Some("example".into()),
            model:Some("model-a".into()),endpoint:"/v1/messages".into(), created_at_ms:1000,
            status_code:200, request_url:"/v1/messages?secret=private-string".into(),
            last_message_content:Some("private-string".into()), error_message:Some("private-string".into()),
            request_headers_json:"private-string".into(),
            routing_diagnostics_json:Some(json!({"harness":{"id":"codex"},
                "content_review":{"review_action":"pass","reason":"private-string"},
                "kiro_refusal_guard":{"action":"history_skip","user_excerpt":"private-string"},
                "moderation_fallback":{"attempted":true,"target_origin":"private-string","provider_usage_body":{"details":"private-string"}},
                "request_chain":{"complete":true,"attempts":[{"error_message":"private-string","account_name":"example",
                    "routing_diagnostics_json":{"session_priority":{"node":"grok"},"payload":"private-string"}}]}
            }).to_string()),
            ..Default::default()
        }
    }

    async fn query(book: &RecentUsage, suffix: &str) -> Value {
        let uri = format!("/admin/llm-gateway/usage?view=live{suffix}")
            .parse()
            .expect("live URI");
        assert!(book.gate(&uri).is_some());
        let resp = book.page(&uri);
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.headers()[header::CACHE_CONTROL], "private, no-store");
        let bytes = to_bytes(resp.into_body(), PAGE_BYTES + 1024)
            .await
            .expect("bounded live response");
        assert!(!std::str::from_utf8(&bytes)
            .expect("UTF-8 response")
            .contains("private-string"));
        serde_json::from_slice(&bytes).expect("live JSON")
    }

    #[tokio::test]
    async fn running_rows_are_replaced_once_and_payloads_stay_private() {
        let book = RecentUsage::default();
        let e = event("usage-a");
        book.publish(RecentUsage::running(&e).expect("running snapshot"));
        let first = query(&book, "&harness=codex").await;
        assert_eq!(first["events"][0]["live_state"], "running");
        let since =
            format!("&harness=codex&since={}", first["version"].as_str().expect("version string"));
        assert_eq!(query(&book, &since).await["unchanged"], true);
        assert_eq!(query(&book, "&status_kind=non_ok").await["events"], json!([]));
        book.publish(RecentUsage::prepare(&e).expect("completed snapshot"));
        book.remove_running("usage-a");
        let updated = query(&book, &since).await;
        assert_eq!(updated["unchanged"], false);
        assert_eq!(updated["events"].as_array().expect("one snapshot").len(), 1);
        assert_eq!(updated["events"][0]["live_state"], "completed");
        assert_eq!(
            serde_json::from_slice::<Value>(&book.read("usage-a").expect("saved summary"))
                .expect("inspect JSON"),
            updated["events"][0]
        );
        let data: Value = serde_json::from_str(
            updated["events"][0]["routing_diagnostics_json"]
                .as_str()
                .expect("routing summary"),
        )
        .expect("routing JSON");
        assert_eq!(
            data["request_chain"]["attempts"][0]["routing_diagnostics_json"]["session_priority"]
                ["node"],
            "grok"
        );
        for excluded in [
            "&key_id=other",
            "&source=archive",
            "&model=other",
            "&account_name=other",
            "&harness=unknown",
            "&review_routes=true",
            "&endpoint=other",
            "&status_code=403",
            "&status_kind=non_ok",
            "&offset=10",
            "&end_ms=1000",
        ] {
            assert_eq!(query(&book, excluded).await["events"], json!([]), "{excluded}");
        }
        assert_eq!(
            query(&book, "&start_ms=1000&key_id=key-only&status_kind=ok").await["events"][0]["id"],
            "usage-a"
        );
        book.publish(RecentUsage::running(&event("canceled")).expect("pending snapshot"));
        book.remove_running("canceled");
        assert!(book.read("canceled").is_none());
        assert!(book
            .gate(&"/usage?source=hot".parse().expect("ordinary URI"))
            .is_none());
    }

    #[tokio::test]
    async fn long_running_rows_survive_hot_row_rollover_and_slow_archives() {
        let book = RecentUsage::default();
        let mut active = event("long");
        active.created_at_ms = 270;
        book.publish(RecentUsage::running(&active).expect("active"));
        book.publish(RecentUsage::prepare(&event("short")).expect("summary"));
        assert_eq!(query(&book, "&limit=1").await["events"][0]["id"], "long");
        {
            let mut cache = book.book.lock();
            // Move wall age forward without sleeping or changing system time.
            let old = std::mem::take(&mut cache.expiry);
            for (until, seq) in old {
                let age = LIFETIME + Duration::from_secs(4);
                cache.rows.get_mut(&seq).expect("row").at -= age;
                cache.expiry.insert((until - age, seq));
            }
        }
        assert!(book.read("long").is_some());
        assert!(book.read("short").is_none());
        book.remove_running("long");
        assert!(book.book.lock().expiry.is_empty());
    }

    #[test]
    fn completed_snapshot_budget_never_owns_bodies_or_an_unbounded_chain() {
        let book = RecentUsage::default();
        let mut e = event("large");
        e.routing_diagnostics_json = Some("x".repeat(300 * 1024));
        book.publish(RecentUsage::prepare(&e).expect("bounded summary"));
        let large = book.read("large").expect("large summary");
        assert!(large.len() < 4096);
        for i in 0..MAX_RECORDS {
            let e = event(&format!("usage-{i}"));
            book.publish(RecentUsage::prepare(&e).expect("test snapshot"));
        }
        assert_eq!(book.book.lock().rows.len(), MAX_RECORDS);
        assert!(book.read("large").is_none());
        assert!(book.book.lock().bytes <= MAX_BYTES);
    }
}
