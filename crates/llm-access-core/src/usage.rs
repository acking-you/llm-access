//! Provider-neutral usage event contract.

mod body;
use std::collections::BTreeMap;

pub use body::UsageBody;
use http::HeaderMap;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::provider::{ProtocolFamily, ProviderType, RouteStrategy};

/// Marks the authenticated internal hop from Codex/Kiro moderation fallback.
pub const MODERATION_FALLBACK_HOP_HEADER: &str = "x-llm-access-moderation-fallback";
/// Correlates the source-key and Cursor-provider usage events.
pub const MODERATION_FALLBACK_INVOCATION_HEADER: &str =
    "x-llm-access-moderation-fallback-invocation-id";
/// Predetermined usage-event id for the source Codex/Kiro key.
pub const MODERATION_FALLBACK_SOURCE_USAGE_HEADER: &str =
    "x-llm-access-moderation-fallback-source-usage-id";
/// Predetermined usage-event id for the Cursor provider request.
pub const MODERATION_FALLBACK_CURSOR_USAGE_HEADER: &str =
    "x-llm-access-moderation-fallback-cursor-usage-id";
/// Structured-review id that authorized the fallback.
pub const MODERATION_FALLBACK_REVIEW_HEADER: &str = "x-llm-access-moderation-fallback-review-id";
/// Client-facing key whose reviewed request entered fallback.
pub const MODERATION_FALLBACK_SOURCE_KEY_HEADER: &str =
    "x-llm-access-moderation-fallback-source-key-id";
/// Client-facing provider (`codex` or `kiro`) that entered fallback.
pub const MODERATION_FALLBACK_SOURCE_PROVIDER_HEADER: &str =
    "x-llm-access-moderation-fallback-source-provider";

/// Trigger for a trusted managed-provider hop.
pub const MODERATION_FALLBACK_TRIGGER_HEADER: &str = "x-llm-access-fallback-trigger";

fn default_fallback_trigger() -> String {
    "moderation".into()
}

/// Correlation and request-payload ownership for an entire Codex fallback
/// chain. Model IDs and the next possible primary ID are reserved before
/// dispatch. Executed attempts are embedded in one terminal source record;
/// managed-provider cost records retain these links to their request owner.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageRequestChain {
    /// Stable logical request identity, independent of any one provider hop.
    pub chain_id: String,
    /// The sole event retaining the original full request.
    pub request_usage_event_id: String,
    /// Bounded ordered IDs for the primary and possible fallback attempts.
    pub attempt_usage_event_ids: Vec<String>,
    /// Global index of the first ID in this view. Full source journals use
    /// zero; internal HTTP headers retain only the previous and future IDs.
    #[serde(default)]
    pub attempt_offset: usize,
    /// Zero-based executed attempt index.
    pub attempt: usize,
    /// Actual preceding attempt, absent on the first attempt.
    pub previous_usage_event_id: Option<String>,
}

impl UsageRequestChain {
    /// Carry bounded correlation across the HTTP hop, even after a large
    /// primary pool. The source journal retains the complete attempt list.
    pub fn header_view(&self) -> Self {
        let start = self
            .attempt
            .saturating_sub(1)
            .saturating_sub(self.attempt_offset);
        let mut view = self.clone();
        view.attempt_usage_event_ids = self
            .attempt_usage_event_ids
            .get(start..)
            .unwrap_or_default()
            .to_vec();
        view.attempt_offset = self.attempt_offset.saturating_add(start);
        view
    }
}

/// Internal correlation, trusted only with the configured provider credential.
pub const REQUEST_CHAIN_HEADER: &str = "x-llm-access-request-chain";

/// Stable parent/child identity shared by both sides of one fallback request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModerationFallbackTrace {
    /// Full request ownership and source-attempt links, when routed by Codex or
    /// Kiro.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_chain: Option<UsageRequestChain>,
    /// moderation, key_route, key_route_review, turn_state_unavailable, or
    /// codex_primary_error or kiro_primary_error.
    #[serde(default = "default_fallback_trigger")]
    pub trigger: String,
    /// Logical fallback invocation id.
    pub invocation_id: String,
    /// Usage event written against the source Codex/Kiro key.
    pub source_usage_event_id: String,
    /// Usage event written against the internal Cursor key.
    pub cursor_usage_event_id: String,
    /// Structured-review id that authorized the fallback.
    pub review_id: String,
    /// Source Codex/Kiro key id.
    pub source_key_id: String,
    /// Source provider name.
    pub source_provider: String,
}

/// Timing fields captured by provider handlers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageTiming {
    /// End-to-end latency in milliseconds.
    pub latency_ms: Option<i64>,
    /// Time waiting for local routing or scheduler in milliseconds.
    pub routing_wait_ms: Option<i64>,
    /// Time from route entry until upstream headers in milliseconds.
    pub upstream_headers_ms: Option<i64>,
    /// Time from upstream headers until upstream body completion in
    /// milliseconds.
    pub post_headers_body_ms: Option<i64>,
    /// Time spent reading the incoming request body in milliseconds.
    pub request_body_read_ms: Option<i64>,
    /// Time spent parsing the incoming request JSON in milliseconds.
    pub request_json_parse_ms: Option<i64>,
    /// Time from route entry until the provider handler has parsed the request.
    pub pre_handler_ms: Option<i64>,
    /// Time spent resolving provider route candidates before scheduler wait.
    ///
    /// JSON may default these four fields. Postcard journal blocks cannot:
    /// nested struct layout is positional, so `llm-usage-journal` keeps a
    /// frozen pre-route-resolve timing type on the legacy decode chain.
    #[serde(default)]
    pub route_resolve_ms: Option<i64>,
    /// Time spent loading the key request snapshot during route resolve.
    #[serde(default)]
    pub route_snapshot_ms: Option<i64>,
    /// Time spent loading account views during route resolve.
    #[serde(default)]
    pub route_account_views_ms: Option<i64>,
    /// Time spent normalizing per-identity RPM limits after candidate load.
    #[serde(default)]
    pub rpm_normalize_ms: Option<i64>,
    /// Time from route entry until first downstream SSE write in milliseconds.
    pub first_sse_write_ms: Option<i64>,
    /// Time from route entry until stream finish in milliseconds.
    pub stream_finish_ms: Option<i64>,
}

/// Stream outcome fields captured by downstream streaming handlers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageStreamDetails {
    /// Whether the downstream SSE stream reached a clean end.
    pub stream_completed_cleanly: Option<bool>,
    /// Whether the downstream SSE stream was dropped before completion.
    pub downstream_disconnect: Option<bool>,
    /// Last downstream SSE event type emitted by the gateway when known.
    pub final_event_type: Option<String>,
    /// Total downstream SSE bytes emitted by the gateway.
    pub bytes_streamed: Option<i64>,
}

/// Same-account upstream retry details captured before the final route result.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageRetryDetails {
    /// Number of upstream attempts retried against the same account.
    pub same_account_retry_count: u64,
    /// Total time intentionally slept before same-account retries.
    pub same_account_retry_delay_ms: i64,
    /// Stable, compact reason labels for same-account retries.
    #[serde(default)]
    pub same_account_retry_reasons: Vec<String>,
}

/// Lightweight snapshot of the final upstream HTTP request.
///
/// This metadata is recorded independently of heavyweight request-body
/// capture so operators can always identify the upstream protocol endpoint
/// without retaining prompt content.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageUpstreamRequest {
    /// HTTP method sent upstream.
    pub method: Option<String>,
    /// Final upstream URL with sensitive URL components redacted.
    pub url: Option<String>,
    /// JSON snapshot of upstream request headers with sensitive values
    /// redacted.
    pub headers_json: Option<String>,
}

impl UsageUpstreamRequest {
    /// Capture safe diagnostics from the exact HTTP request handed to the
    /// provider client.
    pub fn from_http_request(method: &str, url: &Url, headers: &HeaderMap) -> Self {
        Self {
            method: Some(method.to_string()),
            url: Some(redacted_url(url)),
            headers_json: Some(redacted_headers_json(headers)),
        }
    }
}

const REDACTED_VALUE: &str = "<redacted>";

/// Serialize HTTP headers for durable diagnostics while removing credentials
/// and other security-sensitive values.
pub fn redacted_headers_json(headers: &HeaderMap) -> String {
    let mut map = BTreeMap::<String, Vec<String>>::new();
    for name in headers.keys() {
        let key = name.as_str().to_ascii_lowercase();
        let sensitive = is_sensitive_header_name(&key);
        let values = headers
            .get_all(name)
            .iter()
            .map(|value| {
                if sensitive {
                    REDACTED_VALUE.to_string()
                } else {
                    value.to_str().unwrap_or("<non-utf8>").to_string()
                }
            })
            .collect::<Vec<_>>();
        if !values.is_empty() {
            map.insert(key, values);
        }
    }
    serde_json::to_string(&map).unwrap_or_else(|_| "{}".to_string())
}

fn is_sensitive_header_name(name: &str) -> bool {
    matches!(
        name,
        "authorization"
            | "proxy-authorization"
            | "cookie"
            | "set-cookie"
            | "api-key"
            | "x-api-key"
            | "x-admin-token"
            | "x-amz-security-token"
            | "x-goog-api-key"
            | "x-codex-turn-state"
    ) || name.ends_with("-api-key")
}

fn redacted_url(url: &Url) -> String {
    let mut redacted = url.clone();
    if !redacted.username().is_empty() {
        let _ = redacted.set_username(REDACTED_VALUE);
    }
    if redacted.password().is_some() {
        let _ = redacted.set_password(Some(REDACTED_VALUE));
    }

    let query = redacted
        .query_pairs()
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect::<Vec<_>>();
    if !query.is_empty() {
        redacted.set_query(None);
        let mut pairs = redacted.query_pairs_mut();
        for (name, value) in query {
            if is_sensitive_query_name(&name) {
                pairs.append_pair(&name, REDACTED_VALUE);
            } else {
                pairs.append_pair(&name, &value);
            }
        }
    }
    redacted.to_string()
}

fn is_sensitive_query_name(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "access_token"
            | "api_key"
            | "apikey"
            | "authorization"
            | "code"
            | "credential"
            | "key"
            | "password"
            | "secret"
            | "sig"
            | "signature"
            | "token"
            | "x-amz-credential"
            | "x-amz-signature"
    )
}

/// One normalized usage event before persistence.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct UsageEvent {
    /// Stable event id.
    pub event_id: String,
    /// Creation timestamp in Unix milliseconds.
    pub created_at_ms: i64,
    /// Provider type.
    pub provider_type: ProviderType,
    /// Protocol family.
    pub protocol_family: ProtocolFamily,
    /// Key id at event time; empty for account-scoped background maintenance.
    pub key_id: String,
    /// Key name at event time.
    pub key_name: String,
    /// Account name used by the upstream request.
    pub account_name: Option<String>,
    /// Account group id captured at event time.
    pub account_group_id_at_event: Option<String>,
    /// Route strategy captured at event time.
    pub route_strategy_at_event: Option<RouteStrategy>,
    /// Incoming HTTP method.
    pub request_method: String,
    /// Operator-facing request URL.
    pub request_url: String,
    /// Client-facing endpoint.
    pub endpoint: String,
    /// Client-facing model.
    pub model: Option<String>,
    /// Upstream mapped model.
    pub mapped_model: Option<String>,
    /// Final HTTP status code.
    pub status_code: i64,
    /// Request body size in bytes.
    pub request_body_bytes: Option<i64>,
    /// Number of upstream route failovers.
    pub quota_failover_count: u64,
    /// Same-account upstream retry details.
    #[serde(default)]
    pub retry: UsageRetryDetails,
    /// Provider routing diagnostics JSON.
    pub routing_diagnostics_json: Option<String>,
    /// Uncached input tokens.
    pub input_uncached_tokens: i64,
    /// Cached input tokens.
    pub input_cached_tokens: i64,
    /// Output tokens.
    pub output_tokens: i64,
    /// Billable tokens.
    pub billable_tokens: i64,
    /// Credit usage when known.
    pub credit_usage: Option<String>,
    /// Whether normal token usage was unavailable.
    pub usage_missing: bool,
    /// Whether credit usage was unavailable.
    pub credit_usage_missing: bool,
    /// Client IP captured from proxy headers.
    pub client_ip: String,
    /// Best-effort region label for the client IP.
    pub ip_region: String,
    /// JSON snapshot of request headers.
    pub request_headers_json: String,
    /// Lightweight final upstream request metadata.
    #[serde(default)]
    pub upstream_request: UsageUpstreamRequest,
    /// Last user message content when cheaply extractable.
    pub last_message_content: Option<String>,
    /// Original client request body for diagnostic events.
    pub client_request_body_json: Option<UsageBody>,
    /// Upstream request body for diagnostic events.
    pub upstream_request_body_json: Option<UsageBody>,
    /// Canonical full request body for diagnostic events.
    pub full_request_json: Option<UsageBody>,
    /// Best-effort error message surfaced for failed requests.
    pub error_message: Option<String>,
    /// Stable upstream error class for failed requests (e.g. `cyber_policy`,
    /// `server_overloaded`, `invalid_request`), when the failure was
    /// classified.
    #[serde(default)]
    pub error_class: Option<String>,
    /// Whether this event belongs to a Codex session that is now permanently
    /// rejected for this key (the fatal `cyber_policy` strict-session block).
    #[serde(default)]
    pub session_blocked: bool,
    /// Number of images returned by an `images/generations` or `images/edits`
    /// request. `None` for non-image requests; surfaced so the usage UI can
    /// visualize Codex image generation distinctly from token traffic.
    #[serde(default)]
    pub response_image_count: Option<i64>,
    /// Raw error response body surfaced for failed requests.
    pub error_body: Option<String>,
    /// Raw response body captured for explicit diagnostic events.
    #[serde(default)]
    pub response_body: Option<String>,
    /// Provider timing fields.
    pub timing: UsageTiming,
    /// Downstream stream outcome fields.
    #[serde(default)]
    pub stream: UsageStreamDetails,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upstream_snapshot_redacts_credentials_and_keeps_protocol_metadata() {
        let url =
            Url::parse("https://user:password@example.test/v1/messages?api_key=secret&mode=fast")
                .expect("valid URL");
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer secret".parse().expect("header value"));
        headers.insert("x-codex-turn-state", "opaque-ticket".parse().expect("header value"));
        headers.insert("x-amz-security-token", "aws-secret".parse().expect("header value"));
        headers.insert("content-type", "application/json".parse().expect("header value"));

        let snapshot = UsageUpstreamRequest::from_http_request("POST", &url, &headers);

        assert_eq!(snapshot.method.as_deref(), Some("POST"));
        let url = snapshot.url.expect("captured URL");
        assert!(url.contains("%3Credacted%3E:%3Credacted%3E@example.test"));
        assert!(url.contains("api_key=%3Credacted%3E"));
        assert!(url.contains("mode=fast"));
        assert!(!url.contains("password"));
        assert!(!url.contains("secret"));

        let headers: serde_json::Value =
            serde_json::from_str(snapshot.headers_json.as_deref().expect("captured headers"))
                .expect("valid headers JSON");
        assert_eq!(headers["authorization"][0], REDACTED_VALUE);
        assert_eq!(headers["x-codex-turn-state"][0], REDACTED_VALUE);
        assert_eq!(headers["x-amz-security-token"][0], REDACTED_VALUE);
        assert_eq!(headers["content-type"][0], "application/json");
    }
}
