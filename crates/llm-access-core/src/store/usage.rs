//! Usage analytics contracts: event source/status enums, event query/page/
//! totals, chart points, the legacy Kiro-proxy migration record, and the
//! usage-metrics + Kiro-latency-ranking query/view/snapshot types.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::proxy::AdminProxyConfig;
use crate::usage::UsageEvent;

/// Detail data for the inspector. The routing chain, moderation evidence and
/// accounting are available even if raw bodies require an explicit full read.
pub struct UsageEventInspection {
    /// Event after applying the read projection.
    pub event: UsageEvent,
    /// At least one original field was intentionally left out of this response.
    pub payload_deferred: bool,
}

impl UsageEventInspection {
    /// Maximum inline payload budget. A packed store may defer earlier when
    /// the encoded member exceeds this budget, including its diagnostics.
    pub const INLINE_BYTES: usize = 64 * 1024;

    /// Apply the same policy to inline database rows and older stores.
    pub fn from_event(mut event: UsageEvent) -> Self {
        let bytes = [
            event.last_message_content.as_deref(),
            event.client_request_body_json.as_deref(),
            event.upstream_request_body_json.as_deref(),
            event.full_request_json.as_deref(),
            event.error_body.as_deref(),
            event.response_body.as_deref(),
        ]
        .into_iter()
        .flatten()
        .map(str::len)
        .fold(0usize, usize::saturating_add);
        let payload_deferred = bytes > Self::INLINE_BYTES;
        if payload_deferred {
            event.last_message_content = None;
            event.client_request_body_json = None;
            event.upstream_request_body_json = None;
            event.full_request_json = None;
            event.error_body = None;
            event.response_body = None;
        }
        Self {
            event,
            payload_deferred,
        }
    }
}

/// Aggregated control-plane usage delta for one key.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KeyUsageRollupDelta {
    /// Key receiving this rollup delta.
    pub key_id: String,
    /// Uncached input tokens to add.
    pub input_uncached_tokens: i64,
    /// Cached input tokens to add.
    pub input_cached_tokens: i64,
    /// Output tokens to add.
    pub output_tokens: i64,
    /// Billable tokens to add.
    pub billable_tokens: i64,
    /// Credit usage to add.
    pub credit_total: f64,
    /// Count of events whose credit usage was missing.
    pub credit_missing_events: i64,
    /// Latest usage timestamp represented by this delta.
    pub last_used_at_ms: Option<i64>,
}

/// Aggregated durable usage delta for one upstream account and effective model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountModelUsageRollupDelta {
    /// Provider namespace owning the account.
    pub provider_type: String,
    /// Upstream account name captured at event time.
    pub account_name: String,
    /// Effective mapped model, falling back to the client-visible model.
    pub model: String,
    /// Pricing bucket determined per request, before aggregation.
    #[serde(default = "standard_pricing_tier")]
    pub pricing_tier: String,
    /// Cache writes, a subset of the non-read input counter below.
    #[serde(default)]
    pub cache_write_input_tokens: i64,
    /// Uncached input tokens to add.
    pub input_uncached_tokens: i64,
    /// Cached input tokens to add.
    pub input_cached_tokens: i64,
    /// Output tokens to add.
    pub output_tokens: i64,
    /// Billable tokens to add.
    pub billable_tokens: i64,
    /// Count of events whose upstream token usage was unavailable.
    pub usage_missing_events: i64,
    /// Credits explicitly reported for this upstream account, never estimated
    /// from token counts or copied from another account's request-chain total.
    #[serde(default)]
    pub credit_total: f64,
    /// Events for which the upstream did not supply reliable credit metering.
    #[serde(default)]
    pub credit_missing_events: i64,
    /// False for legacy payloads that did not retain account credit
    /// attribution.
    #[serde(default)]
    pub credit_accounting_recorded: bool,
    /// Latest usage timestamp represented by this delta.
    pub last_used_at_ms: Option<i64>,
}

impl AccountModelUsageRollupDelta {
    /// Account costs retained by a complete request, including failed attempts.
    pub fn all_from_usage_event(event: &UsageEvent) -> anyhow::Result<Vec<Self>> {
        if let Some(accounting) = RequestUsageAccounting::from_usage_event(event)? {
            return Ok(accounting.accounts);
        }
        Ok(Self::from_usage_event(event).into_iter().collect())
    }

    /// Build an account/model delta when the event has an upstream account.
    pub fn from_usage_event(event: &UsageEvent) -> Option<Self> {
        if is_codex_fallback_observation(event) {
            return None;
        }
        let account_name = event.account_name.as_deref()?.trim();
        if account_name.is_empty() {
            return None;
        }
        let model = event
            .mapped_model
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .or_else(|| {
                event
                    .model
                    .as_deref()
                    .filter(|value| !value.trim().is_empty())
            })
            .unwrap_or("(unknown)")
            .trim();
        let (input_uncached_tokens, input_cached_tokens, cache_write_input_tokens) =
            account_input_tokens(event);
        let credit = event.credit_usage.as_deref().and_then(|raw| {
            raw.parse::<f64>()
                .ok()
                .filter(|value| value.is_finite() && *value >= 0.0)
        });
        Some(Self {
            provider_type: event.provider_type.as_storage_str().to_string(),
            account_name: account_name.to_string(),
            model: model.to_string(),
            pricing_tier: account_usage_pricing_tier(event, model),
            cache_write_input_tokens,
            input_uncached_tokens,
            input_cached_tokens,
            output_tokens: event.output_tokens.max(0),
            billable_tokens: event.billable_tokens.max(0),
            usage_missing_events: i64::from(event.usage_missing),
            credit_total: if event.credit_usage_missing { 0.0 } else { credit.unwrap_or(0.0) },
            credit_missing_events: i64::from(
                event.credit_usage_missing || (event.credit_usage.is_some() && credit.is_none()),
            ),
            credit_accounting_recorded: true,
            last_used_at_ms: Some(event.created_at_ms),
        })
    }

    /// Add another delta for the same provider/account/model tuple.
    pub fn add_assign(&mut self, other: &Self) {
        self.cache_write_input_tokens = self
            .cache_write_input_tokens
            .saturating_add(other.cache_write_input_tokens);
        self.input_uncached_tokens = self
            .input_uncached_tokens
            .saturating_add(other.input_uncached_tokens);
        self.input_cached_tokens = self
            .input_cached_tokens
            .saturating_add(other.input_cached_tokens);
        self.output_tokens = self.output_tokens.saturating_add(other.output_tokens);
        self.billable_tokens = self.billable_tokens.saturating_add(other.billable_tokens);
        self.usage_missing_events = self
            .usage_missing_events
            .saturating_add(other.usage_missing_events);
        self.credit_total += other.credit_total;
        self.credit_missing_events = self
            .credit_missing_events
            .saturating_add(other.credit_missing_events);
        self.credit_accounting_recorded &= other.credit_accounting_recorded;
        self.last_used_at_ms = match (self.last_used_at_ms, other.last_used_at_ms) {
            (Some(current), Some(next)) => Some(current.max(next)),
            (None, next) => next,
            (current, None) => current,
        };
    }
}

fn standard_pricing_tier() -> String {
    "standard".to_string()
}

fn codex_usage_diagnostics(event: &UsageEvent) -> Option<serde_json::Value> {
    (event.provider_type == crate::provider::ProviderType::Codex)
        .then_some(event.routing_diagnostics_json.as_deref())
        .flatten()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|value| value.get("codex_usage").cloned())
}

/// Account pricing uses non-read input with writes as a named subset.
/// Cursor-family journal events keep cache reads and writes together in the
/// cached counter; repartition only a reported write count for this view.
/// Key quota totals and the original event remain unchanged.
fn account_input_tokens(event: &UsageEvent) -> (i64, i64, i64) {
    let uncached = event.input_uncached_tokens.max(0);
    let cached = event.input_cached_tokens.max(0);
    if !matches!(
        event.provider_type,
        crate::provider::ProviderType::Cursor | crate::provider::ProviderType::Antigravity
    ) {
        return (uncached, cached, codex_cache_write_input_tokens(event));
    }
    let write = event
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|value| {
            value
                .pointer("/cursor_usage/cache_write_tokens")
                .and_then(serde_json::Value::as_u64)
        })
        .filter(|write| *write <= cached as u64)
        .unwrap_or(0) as i64;
    (uncached.saturating_add(write), cached - write, write)
}

fn codex_cache_write_input_tokens(event: &UsageEvent) -> i64 {
    codex_usage_diagnostics(event)
        .and_then(|value| {
            value
                .get("cache_write_input_tokens")
                .and_then(serde_json::Value::as_u64)
        })
        .unwrap_or(0)
        .min(event.input_uncached_tokens.max(0) as u64) as i64
}

fn account_usage_pricing_tier(event: &UsageEvent, model: &str) -> String {
    if event.provider_type == crate::provider::ProviderType::Antigravity
        && matches!(
            model,
            "gemini-2.5-pro" | "gemini-3.1-pro-high" | "gemini-3.1-pro-low" | "gemini-pro-agent"
        )
    {
        return if event
            .input_uncached_tokens
            .saturating_add(event.input_cached_tokens)
            > 200_000
        {
            "long_context_standard".to_string()
        } else {
            standard_pricing_tier()
        };
    }
    // Exact published model policy, not a prefix guess or a Key quota multiplier.
    // The same rules are published for each model under
    // https://developers.openai.com/api/docs/models/<model-id>
    if event.provider_type != crate::provider::ProviderType::Codex
        || !matches!(
            model,
            "gpt-6-astra" | "gpt-6.1-sol" | "gpt-6-sol" | "gpt-6-luna" | "gpt-5.6-sol"
        )
    {
        return standard_pricing_tier();
    }
    let diagnostics = codex_usage_diagnostics(event);
    let tier = match diagnostics
        .as_ref()
        .and_then(|value| value.get("service_tier"))
        .and_then(serde_json::Value::as_str)
    {
        Some("priority" | "fast") => "priority",
        Some("ultrafast") => "ultrafast",
        Some("flex") => "flex",
        _ => "standard",
    };
    if model == "gpt-5.6-sol" {
        return if tier == "ultrafast" { tier.to_string() } else { standard_pricing_tier() };
    }
    if event
        .input_uncached_tokens
        .saturating_add(event.input_cached_tokens)
        > 272_000
    {
        format!("long_context_{tier}")
    } else {
        tier.to_string()
    }
}

impl AccountModelUsageRollupDelta {
    /// Identity including the request-level pricing bucket.
    pub fn aggregation_key(&self) -> (String, String, String, String) {
        (
            self.provider_type.clone(),
            self.account_name.clone(),
            self.model.clone(),
            self.pricing_tier.clone(),
        )
    }
}

impl KeyUsageRollupDelta {
    /// Build a single-key rollup delta from one raw usage event.
    pub fn from_usage_event(event: &UsageEvent) -> anyhow::Result<Self> {
        if let Some(accounting) = RequestUsageAccounting::from_usage_event(event)? {
            return Ok(accounting.key);
        }
        if is_codex_fallback_observation(event) {
            return Ok(Self {
                key_id: event.key_id.clone(),
                input_uncached_tokens: 0,
                input_cached_tokens: 0,
                output_tokens: 0,
                billable_tokens: 0,
                credit_total: 0.0,
                credit_missing_events: 0,
                last_used_at_ms: Some(event.created_at_ms),
            });
        }
        let (credit_total, credit_missing_events) = match event.credit_usage.as_deref() {
            Some(raw) => match raw.parse::<f64>() {
                Ok(value) if value.is_finite() => (value, event.credit_usage_missing as i64),
                _ => (0.0, 1),
            },
            None => (0.0, event.credit_usage_missing as i64),
        };
        Ok(Self {
            key_id: event.key_id.clone(),
            input_uncached_tokens: event.input_uncached_tokens.max(0),
            input_cached_tokens: event.input_cached_tokens.max(0),
            output_tokens: event.output_tokens.max(0),
            billable_tokens: event.billable_tokens.max(0),
            credit_total,
            credit_missing_events,
            last_used_at_ms: Some(event.created_at_ms),
        })
    }

    /// Add another delta for the same key.
    pub fn add_assign(&mut self, other: &Self) {
        self.input_uncached_tokens = self
            .input_uncached_tokens
            .saturating_add(other.input_uncached_tokens);
        self.input_cached_tokens = self
            .input_cached_tokens
            .saturating_add(other.input_cached_tokens);
        self.output_tokens = self.output_tokens.saturating_add(other.output_tokens);
        self.billable_tokens = self.billable_tokens.saturating_add(other.billable_tokens);
        self.credit_total += other.credit_total;
        self.credit_missing_events = self
            .credit_missing_events
            .saturating_add(other.credit_missing_events);
        self.last_used_at_ms = match (self.last_used_at_ms, other.last_used_at_ms) {
            (Some(current), Some(next)) => Some(current.max(next)),
            (None, next) => next,
            (current, None) => current,
        };
    }

    /// Subtract another delta after it has been durably applied.
    pub fn subtract_assign(&mut self, other: &Self) {
        self.input_uncached_tokens = self
            .input_uncached_tokens
            .saturating_sub(other.input_uncached_tokens);
        self.input_cached_tokens = self
            .input_cached_tokens
            .saturating_sub(other.input_cached_tokens);
        self.output_tokens = self.output_tokens.saturating_sub(other.output_tokens);
        self.billable_tokens = self.billable_tokens.saturating_sub(other.billable_tokens);
        self.credit_total = (self.credit_total - other.credit_total).max(0.0);
        self.credit_missing_events = self
            .credit_missing_events
            .saturating_sub(other.credit_missing_events);
        if self.last_used_at_ms == other.last_used_at_ms {
            self.last_used_at_ms = None;
        }
    }

    /// Whether all additive counters in this delta are zero.
    pub fn is_zero(&self) -> bool {
        self.input_uncached_tokens == 0
            && self.input_cached_tokens == 0
            && self.output_tokens == 0
            && self.billable_tokens == 0
            && self.credit_total == 0.0
            && self.credit_missing_events == 0
    }
}

/// Explicit billing provenance for one request spanning several upstreams.
/// Stored with request diagnostics so replay retains the original account and
/// pricing boundaries even though analytics receives just one request event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RequestUsageAccounting {
    /// The source key's actual charges, excluding fallback observations.
    pub key: KeyUsageRollupDelta,
    /// Account/model costs from each billable upstream attempt.
    pub accounts: Vec<AccountModelUsageRollupDelta>,
}

impl RequestUsageAccounting {
    fn from_usage_event(event: &UsageEvent) -> anyhow::Result<Option<Self>> {
        let Some(raw) = event
            .routing_diagnostics_json
            .as_deref()
            .filter(|raw| raw.contains("\"request_accounting\""))
        else {
            return Ok(None);
        };
        // Ignore other fields while deserializing. A long chain can contain
        // several MiB of route diagnostics that the rollup never reads.
        #[derive(Deserialize)]
        struct Envelope {
            #[serde(default, deserialize_with = "read_accounting")]
            request_accounting: Option<RequestUsageAccounting>,
        }
        fn read_accounting<'de, D: serde::Deserializer<'de>>(
            de: D,
        ) -> Result<Option<RequestUsageAccounting>, D::Error> {
            // Absence is a legacy record. Explicit null is corrupt accounting.
            RequestUsageAccounting::deserialize(de).map(Some)
        }
        let Some(accounting) = serde_json::from_str::<Envelope>(raw)?.request_accounting else {
            return Ok(None);
        };
        anyhow::ensure!(accounting.key.key_id == event.key_id, "request accounting key mismatch");
        Ok(Some(accounting))
    }
}

// The source event preserves target token counts for inspection; it represents
// no Codex upstream work. The linked provider event owns account/key cost.
fn is_codex_fallback_observation(event: &UsageEvent) -> bool {
    event.provider_type == crate::provider::ProviderType::Codex
        && event
            .routing_diagnostics_json
            .as_deref()
            .filter(|raw| raw.contains("\"fallback_observation\""))
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
            .is_some_and(|diagnostics| diagnostics["billing_scope"] == "fallback_observation")
}

/// Exact last-used timestamp cardinality represented by one rollup batch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyUsageRollupLastUsedCount {
    /// Key receiving this timestamp contribution.
    pub key_id: String,
    /// Usage timestamp in Unix milliseconds.
    pub last_used_at_ms: i64,
    /// Number of raw events for this key at this timestamp.
    pub count: u64,
}

/// One durable, idempotently applied control-plane rollup batch.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UsageRollupBatch {
    /// Stable id used by control stores for replay deduplication.
    pub batch_id: String,
    /// Optional source node id for diagnostics.
    pub source_node_id: Option<String>,
    /// Batch creation timestamp in Unix milliseconds.
    pub created_at_ms: i64,
    /// Number of raw usage events represented by this aggregated batch.
    pub source_event_count: u64,
    /// Per-key rollup deltas.
    pub deltas: Vec<KeyUsageRollupDelta>,
    /// Per-key timestamp cardinalities used to update in-memory quota overlays
    /// exactly when an aggregated batch is replayed or applied later.
    #[serde(default)]
    pub last_used_at_ms_counts: Vec<KeyUsageRollupLastUsedCount>,
    /// Per-upstream-account and effective-model rollup deltas. Kept separate
    /// from per-key quota deltas so analytics retention cannot erase account
    /// totals.
    #[serde(default)]
    pub account_model_deltas: Vec<AccountModelUsageRollupDelta>,
}

impl UsageRollupBatch {
    /// Aggregate raw usage events into one idempotent rollup batch.
    pub fn from_usage_events(
        batch_id: String,
        source_node_id: Option<String>,
        created_at_ms: i64,
        events: &[UsageEvent],
    ) -> anyhow::Result<Self> {
        let mut deltas = BTreeMap::<String, KeyUsageRollupDelta>::new();
        let mut last_used_counts = BTreeMap::<(String, i64), u64>::new();
        let mut account_model_deltas =
            BTreeMap::<(String, String, String, String), AccountModelUsageRollupDelta>::new();
        for event in events {
            if !event.key_id.is_empty() {
                let delta = KeyUsageRollupDelta::from_usage_event(event)?;
                if let Some(last_used_at_ms) = delta.last_used_at_ms {
                    let key = (delta.key_id.clone(), last_used_at_ms);
                    let count = last_used_counts.entry(key).or_insert(0);
                    *count = count.saturating_add(1);
                }
                deltas
                    .entry(delta.key_id.clone())
                    .and_modify(|current| current.add_assign(&delta))
                    .or_insert(delta);
            }
            for delta in AccountModelUsageRollupDelta::all_from_usage_event(event)? {
                let key = delta.aggregation_key();
                account_model_deltas
                    .entry(key)
                    .and_modify(|current| current.add_assign(&delta))
                    .or_insert(delta);
            }
        }
        Ok(Self {
            batch_id,
            source_node_id,
            created_at_ms,
            source_event_count: events.len() as u64,
            deltas: deltas.into_values().collect(),
            last_used_at_ms_counts: last_used_counts
                .into_iter()
                .map(|((key_id, last_used_at_ms), count)| KeyUsageRollupLastUsedCount {
                    key_id,
                    last_used_at_ms,
                    count,
                })
                .collect(),
            account_model_deltas: account_model_deltas.into_values().collect(),
        })
    }

    /// Return true if this batch has no deltas to apply.
    pub fn is_empty(&self) -> bool {
        self.deltas.is_empty() && self.account_model_deltas.is_empty()
    }
}

/// Summary returned by idempotent rollup batch sinks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UsageRollupApplyReport {
    /// Batches newly applied in this call.
    pub applied_batch_count: usize,
    /// Batches already recorded and therefore skipped.
    pub already_applied_batch_count: usize,
    /// Delta rows newly considered for application.
    pub delta_count: usize,
    /// Delta rows skipped because their key no longer exists.
    pub missing_key_delta_count: usize,
}

/// A rollup batch id was replayed with different content.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("usage rollup batch id `{batch_id}` was replayed with a different digest")]
pub struct UsageRollupDigestMismatch {
    /// Conflicting rollup batch id.
    pub batch_id: String,
}

/// Physical usage-event source queried by admin and public compatibility views.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum UsageEventSource {
    /// Query the currently writable active usage store.
    Hot,
    /// Query immutable archived usage segments.
    Archive,
    /// Query both active and archived usage data.
    #[default]
    All,
}

impl UsageEventSource {
    /// Parse a user-facing query value.
    pub fn from_query_value(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "hot" => Some(Self::Hot),
            "archive" | "archived" => Some(Self::Archive),
            "all" => Some(Self::All),
            _ => None,
        }
    }

    /// Whether active usage rows should be consulted.
    pub fn includes_hot(self) -> bool {
        matches!(self, Self::Hot | Self::All)
    }

    /// Whether archived usage rows should be consulted.
    pub fn includes_archive(self) -> bool {
        matches!(self, Self::Archive | Self::All)
    }
}

/// Paginated usage-event query used by admin and public compatibility views.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UsageEventStatusKind {
    /// Only requests that completed with HTTP 200.
    Ok,
    /// Any non-200 request, regardless of the exact status code.
    NonOk,
}

impl UsageEventStatusKind {
    /// Parse the public query-string value into a typed status bucket.
    pub fn from_query_value(value: &str) -> Option<Self> {
        match value {
            "ok" => Some(Self::Ok),
            "non_ok" => Some(Self::NonOk),
            _ => None,
        }
    }

    /// Stable query-string value used by HTTP handlers and tests.
    pub fn as_query_value(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::NonOk => "non_ok",
        }
    }
}

/// Validated harness selection for Usage. Only unidentified clients can be
/// drilled into by anonymous tool-catalog signature.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageHarnessFilter {
    id: &'static str,
    signature: Option<String>,
}

impl UsageHarnessFilter {
    /// Parse an operator filter. Never accept a raw tool name.
    pub fn parse(
        id: Option<&str>,
        signature: Option<String>,
    ) -> Result<Option<Self>, &'static str> {
        const IDS: &[&str] = &[
            "codex",
            "claude-code",
            "opencode",
            "pi",
            "omp",
            "dsh",
            "unknown",
            "no_tools",
            "internal",
            "legacy",
            "unavailable",
        ];
        let Some(id) = id.filter(|value| !value.is_empty()) else {
            return if signature.is_some() {
                Err("harness_signature requires harness=unknown")
            } else {
                Ok(None)
            };
        };
        let id = IDS
            .iter()
            .copied()
            .find(|value| *value == id)
            .ok_or("invalid harness")?;
        if signature
            .as_deref()
            .is_some_and(|value| id != "unknown" || !Self::valid_signature(value))
        {
            return Err("invalid harness_signature for this harness");
        }
        Ok(Some(Self {
            id,
            signature,
        }))
    }

    /// Exactly the lowercase digest form emitted by the classifier.
    pub fn valid_signature(value: &str) -> bool {
        value.len() == 24
            && value
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    }

    /// Stable classification ID.
    pub fn id(&self) -> &'static str {
        self.id
    }
    /// Optional unknown-client fingerprint.
    pub fn signature(&self) -> Option<&str> {
        self.signature.as_deref()
    }
    /// Only aggregate when the operator opens the unknown-client overview.
    pub fn overview(&self) -> bool {
        self.id == "unknown" && self.signature.is_none()
    }
}

/// One anonymous unknown tool surface across the filtered result set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnknownHarnessGroup {
    /// Absent for malformed or over-budget catalogs.
    pub signature: Option<String>,
    /// Tool count of the representative request.
    pub tool_count: i64,
    /// Number of matching requests before pagination.
    pub request_count: usize,
    /// Terminal local harness rejections, excluding other 403 responses.
    #[serde(default)]
    pub blocked_count: usize,
    /// First rejection was a declaration without an equivalent operation.
    #[serde(default)]
    pub no_equivalent_count: usize,
    /// Requests whose first rejection was a parameter or target collision.
    #[serde(default)]
    pub collision_count: usize,
    /// Requests whose first rejection was an incompatible schema.
    #[serde(default)]
    pub schema_count: usize,
    /// Latest occurrence in Unix milliseconds.
    pub last_seen_ms: i64,
    /// Request ID for the latest occurrence under the same filters.
    pub example_event_id: String,
}

/// Paginated usage-event query used by admin and public compatibility views.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageEventQuery {
    /// Inspect content denials and their final routing outcomes across pages.
    pub review_routes: bool,
    /// Client classification, independent of the selected provider and model.
    pub harness: Option<UsageHarnessFilter>,
    /// Optional key filter.
    pub key_id: Option<String>,
    /// Optional provider filter.
    pub provider_type: Option<String>,
    /// Optional model filter.
    pub model: Option<String>,
    /// Optional account filter.
    pub account_name: Option<String>,
    /// Optional endpoint filter.
    pub endpoint: Option<String>,
    /// Optional status code filter.
    pub status_code: Option<i32>,
    /// Optional status bucket filter for common "200 vs non-200" analysis.
    pub status_kind: Option<UsageEventStatusKind>,
    /// Physical usage event source.
    pub source: UsageEventSource,
    /// Optional inclusive lower creation timestamp bound in Unix milliseconds.
    pub start_ms: Option<i64>,
    /// Optional exclusive upper creation timestamp bound in Unix milliseconds.
    pub end_ms: Option<i64>,
    /// Page limit.
    pub limit: usize,
    /// Page offset.
    pub offset: usize,
}

/// Aggregate totals over a filtered usage-event result set.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct UsageEventTotals {
    /// Count of matching events.
    pub event_count: usize,
    /// Sum of uncached input tokens across all matches.
    pub input_uncached_tokens: u64,
    /// Sum of cached input tokens across all matches.
    pub input_cached_tokens: u64,
    /// Sum of output tokens across all matches.
    pub output_tokens: u64,
    /// Sum of billable tokens across all matches.
    pub billable_tokens: u64,
    /// Sum of credit usage across matches whose credit could be aggregated.
    pub credit_total: f64,
    /// Matches whose credit is NOT included in `credit_total`: either the
    /// upstream flagged credit as missing, or the value came from a rollup
    /// path that does not carry credit (archived field rollups).
    pub credit_missing_events: u64,
}

/// One count per business request, including non-403 fallback outcomes.
/// A dispatch is a gateway HTTP attempt, not a model invoice. Historical
/// decisions without a transport marker never imply a successful dispatch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageReviewRoutes {
    /// Previous decisions reused without another reviewer request.
    pub reused: usize,
    /// Confirmed outbound dispatches, counted once across retries.
    pub dispatched: usize,
    /// Subset of dispatches addressed to Grok Build.
    pub grok_build: usize,
    /// Completed 2xx replies after dispatch.
    pub succeeded: usize,
    /// Denials stopped before a downstream dispatch.
    pub stopped: usize,
    /// Stops explicitly attributed to a local limit or exhaustion.
    pub limited: usize,
    /// Legacy summaries without enough evidence to assign a disposition.
    pub unverified: usize,
}

/// Bounds of missing archives in a completed read. Catalog row counts
/// refer to the whole files, never an estimate for the user's filters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageArchiveGap {
    /// Number of absent files excluded from both the page and totals.
    pub segments: usize,
    /// Number of rows in those complete files according to the catalog.
    pub catalog_rows: usize,
    /// Oldest timestamp, if known for all affected files.
    pub start_ms: Option<i64>,
    /// Newest timestamp, if known for all affected files.
    pub end_ms: Option<i64>,
}

/// An interactive scan only publishes a page after all partitions agree.
/// Pending counts refer to immutable partitions, never to usage events.
#[derive(Debug, Clone, PartialEq)]
pub enum UsageEventScan {
    /// Totals for readable partitions, their coverage and the requested page.
    Ready(Box<UsageEventPage>),
    /// Repeat the same read to continue warming immutable aggregates.
    Pending {
        /// Number of archive partitions already processed.
        completed: usize,
        /// Number of candidate archive partitions in the current catalog.
        segments: usize,
    },
}

/// Usage-event page returned by the analytics store.
#[derive(Debug, Clone, PartialEq)]
pub struct UsageEventPage {
    /// Present only if the request excluded unreadable, missing archives.
    pub archive_gap: Option<UsageArchiveGap>,
    /// Filter-wide disposition counts, only on an explicit review query.
    pub review_routes: Option<UsageReviewRoutes>,
    /// Bounded cross-page breakdown, only for the unknown harness overview.
    pub unknown_harnesses: Vec<UnknownHarnessGroup>,
    /// Total matching rows.
    pub total: usize,
    /// Page offset.
    pub offset: usize,
    /// Page limit.
    pub limit: usize,
    /// Whether more rows remain after this page.
    pub has_more: bool,
    /// Aggregate totals over the full filtered result set.
    pub totals: UsageEventTotals,
    /// Usage events in newest-first order.
    pub events: Vec<UsageEvent>,
}

/// One public usage chart bucket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageChartPoint {
    /// Bucket start timestamp in Unix milliseconds.
    pub bucket_start_ms: i64,
    /// Token total for the bucket.
    pub tokens: u64,
}

/// Query for per-proxy traffic analytics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProxyTrafficQuery {
    /// Optional exact proxy config id filter.
    pub proxy_config_id: Option<String>,
    /// Optional provider filter.
    pub provider_type: Option<String>,
    /// Physical usage-event source.
    pub source: UsageEventSource,
    /// Inclusive lower timestamp bound in Unix milliseconds.
    pub start_ms: i64,
    /// Exclusive upper timestamp bound in Unix milliseconds.
    pub end_ms: i64,
    /// Chart bucket width in milliseconds.
    pub bucket_ms: i64,
}

/// Traffic totals using usage-event body-size fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ProxyTrafficTotals {
    /// Number of usage events represented by this aggregate.
    pub event_count: u64,
    /// Sum of request body bytes.
    pub request_bytes: u64,
    /// Sum of streamed response body bytes.
    pub response_bytes: u64,
    /// Sum of request and response bytes.
    pub total_bytes: u64,
}

impl ProxyTrafficTotals {
    /// Add another traffic aggregate.
    pub fn add_assign(&mut self, other: Self) {
        self.event_count = self.event_count.saturating_add(other.event_count);
        self.request_bytes = self.request_bytes.saturating_add(other.request_bytes);
        self.response_bytes = self.response_bytes.saturating_add(other.response_bytes);
        self.total_bytes = self.total_bytes.saturating_add(other.total_bytes);
    }
}

/// One traffic chart bucket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProxyTrafficPoint {
    /// Bucket start timestamp in Unix milliseconds.
    pub bucket_start_ms: i64,
    /// Number of usage events represented by this bucket.
    pub event_count: u64,
    /// Sum of request body bytes.
    pub request_bytes: u64,
    /// Sum of streamed response body bytes.
    pub response_bytes: u64,
    /// Sum of request and response bytes.
    pub total_bytes: u64,
}

impl ProxyTrafficPoint {
    /// Add traffic totals into this point.
    pub fn add_totals(&mut self, totals: ProxyTrafficTotals) {
        self.event_count = self.event_count.saturating_add(totals.event_count);
        self.request_bytes = self.request_bytes.saturating_add(totals.request_bytes);
        self.response_bytes = self.response_bytes.saturating_add(totals.response_bytes);
        self.total_bytes = self.total_bytes.saturating_add(totals.total_bytes);
    }
}

/// Per-proxy traffic aggregate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProxyTrafficProxySummary {
    /// Stable grouping key.
    pub proxy_key: String,
    /// Proxy config id when known.
    pub proxy_config_id: Option<String>,
    /// Proxy config name when known.
    pub proxy_config_name: Option<String>,
    /// Proxy URL when known.
    pub proxy_url: Option<String>,
    /// Proxy source (`fixed`, `binding`, `none`, ...).
    pub proxy_source: Option<String>,
    /// Traffic totals for this proxy.
    pub totals: ProxyTrafficTotals,
}

/// Full per-proxy traffic snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProxyTrafficSnapshot {
    /// Generation timestamp in Unix milliseconds.
    pub generated_at_ms: i64,
    /// Inclusive lower timestamp bound in Unix milliseconds.
    pub start_ms: i64,
    /// Exclusive upper timestamp bound in Unix milliseconds.
    pub end_ms: i64,
    /// Effective provider filter.
    pub provider_type: Option<String>,
    /// Effective usage source.
    pub source: UsageEventSource,
    /// Effective proxy config id filter.
    pub proxy_config_id: Option<String>,
    /// Effective bucket width in milliseconds.
    pub bucket_ms: i64,
    /// Window totals.
    pub totals: ProxyTrafficTotals,
    /// Time-series totals.
    pub points: Vec<ProxyTrafficPoint>,
    /// Per-proxy totals.
    pub proxies: Vec<ProxyTrafficProxySummary>,
}

/// Result of migrating legacy embedded Kiro proxy fields into shared proxy
/// configs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdminLegacyKiroProxyMigration {
    /// Proxy configs created during migration.
    pub created_configs: Vec<AdminProxyConfig>,
    /// Existing proxy configs reused by matching legacy tuples.
    pub reused_configs: Vec<AdminProxyConfig>,
    /// Kiro account names updated by migration.
    pub migrated_account_names: Vec<String>,
}

/// Distinct values available for usage filter autocomplete.
#[derive(Debug, Clone, Default)]
pub struct UsageFilterOptions {
    /// Distinct model names.
    pub models: Vec<String>,
    /// Distinct account names.
    pub accounts: Vec<String>,
    /// Distinct endpoint values.
    pub endpoints: Vec<String>,
}

/// Query for recent operational monitoring metrics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageMetricsQuery {
    /// Optional provider filter.
    pub provider_type: Option<String>,
    /// Physical usage-event source.
    pub source: UsageEventSource,
    /// Inclusive lower timestamp bound in Unix milliseconds.
    pub start_ms: i64,
    /// Exclusive upper timestamp bound in Unix milliseconds.
    pub end_ms: i64,
    /// Per-section top-N limit.
    pub top_limit: usize,
}

/// High-level aggregate over one monitoring window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct UsageMetricsSummary {
    /// Total requests in the window.
    pub total_requests: u64,
    /// Successful HTTP 200 requests.
    pub ok_requests: u64,
    /// Non-200 requests.
    pub non_ok_requests: u64,
    /// Distinct account count observed in the window.
    pub distinct_accounts: usize,
    /// Distinct proxy identities observed in the window.
    pub distinct_proxies: usize,
    /// Samples carrying first-token timing.
    pub first_token_samples: u64,
    /// Average first-token latency in milliseconds.
    pub avg_first_token_ms: Option<f64>,
    /// Maximum first-token latency in milliseconds.
    pub max_first_token_ms: Option<i64>,
    /// Average end-to-end latency in milliseconds.
    pub avg_latency_ms: Option<f64>,
    /// Average routing wait in milliseconds.
    pub avg_routing_wait_ms: Option<f64>,
    /// Requests that experienced at least one quota failover.
    pub failover_request_count: u64,
    /// Total quota-failover count across all requests.
    pub total_quota_failovers: u64,
    /// Downstream disconnect count.
    pub downstream_disconnect_count: u64,
    /// Requests missing regular token usage.
    pub usage_missing_count: u64,
    /// Requests missing credit usage.
    pub credit_usage_missing_count: u64,
    /// Requests that recorded at least one route cooldown decision.
    #[serde(default)]
    pub cooldown_request_count: u64,
    /// Individual cooldown decisions recorded by the dispatcher.
    #[serde(default)]
    pub cooldown_event_count: u64,
    /// Cooldown reasons observed in the window.
    #[serde(default)]
    pub cooldown_reasons: Vec<UsageMetricsReasonView>,
    /// Route rejection reasons observed in the window.
    #[serde(default)]
    pub route_rejection_reasons: Vec<UsageMetricsReasonView>,
    /// Same-account retry reasons observed in the window.
    #[serde(default)]
    pub retry_reasons: Vec<UsageMetricsReasonView>,
}

/// Count of one diagnostic reason in a metrics window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct UsageMetricsReasonView {
    /// Stable machine-readable reason label.
    pub reason: String,
    /// Number of individual diagnostic events carrying this reason.
    pub event_count: u64,
    /// Number of distinct usage requests carrying this reason.
    pub request_count: u64,
}

/// One grouped monitoring row for accounts or proxies.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct UsageMetricsDimensionView {
    /// Stable grouping key.
    pub key: String,
    /// Human-readable label.
    pub label: String,
    /// Account name when this row represents an account.
    pub account_name: Option<String>,
    /// Proxy config id when known.
    pub proxy_config_id: Option<String>,
    /// Proxy config name when known.
    pub proxy_config_name: Option<String>,
    /// Proxy URL when known.
    pub proxy_url: Option<String>,
    /// Proxy source (`fixed`, `binding`, `none`, ...).
    pub proxy_source: Option<String>,
    /// Total requests in this group.
    pub request_count: u64,
    /// Successful HTTP 200 requests.
    pub ok_count: u64,
    /// Non-200 requests.
    pub non_ok_count: u64,
    /// Samples carrying first-token timing.
    pub first_token_samples: u64,
    /// Average first-token latency in milliseconds.
    pub avg_first_token_ms: Option<f64>,
    /// Maximum first-token latency in milliseconds.
    pub max_first_token_ms: Option<i64>,
    /// Samples carrying routing-wait timing.
    pub routing_wait_samples: u64,
    /// Average routing-wait latency in milliseconds.
    pub avg_routing_wait_ms: Option<f64>,
    /// Maximum routing-wait latency in milliseconds.
    pub max_routing_wait_ms: Option<i64>,
    /// Requests that experienced quota failover.
    pub failover_request_count: u64,
    /// Sum of quota-failover counts.
    pub total_quota_failovers: u64,
    /// Downstream disconnect count.
    pub downstream_disconnect_count: u64,
    /// Requests missing regular token usage.
    pub usage_missing_count: u64,
    /// Requests missing credit usage.
    pub credit_usage_missing_count: u64,
}

/// One non-OK status-code aggregate row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct UsageMetricsStatusCodeView {
    /// HTTP status code.
    pub status_code: i32,
    /// Number of matching requests.
    pub request_count: u64,
}

/// Full monitoring snapshot for one recent window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct UsageMetricsSnapshot {
    /// Generation timestamp in Unix milliseconds.
    pub generated_at_ms: i64,
    /// Inclusive lower timestamp bound in Unix milliseconds.
    pub start_ms: i64,
    /// Exclusive upper timestamp bound in Unix milliseconds.
    pub end_ms: i64,
    /// Effective provider filter.
    pub provider_type: Option<String>,
    /// Effective usage source.
    pub source: UsageEventSource,
    /// Window-level summary.
    pub summary: UsageMetricsSummary,
    /// Highest first-token-latency accounts.
    pub top_first_token_accounts: Vec<UsageMetricsDimensionView>,
    /// Highest first-token-latency proxies.
    pub top_first_token_proxies: Vec<UsageMetricsDimensionView>,
    /// Largest non-OK account distributions.
    pub top_non_ok_accounts: Vec<UsageMetricsDimensionView>,
    /// Largest non-OK proxy distributions.
    pub top_non_ok_proxies: Vec<UsageMetricsDimensionView>,
    /// Highest routing-wait accounts.
    pub top_routing_wait_accounts: Vec<UsageMetricsDimensionView>,
    /// Highest routing-wait proxies.
    pub top_routing_wait_proxies: Vec<UsageMetricsDimensionView>,
    /// Largest quota-failover account distributions.
    pub top_failover_accounts: Vec<UsageMetricsDimensionView>,
    /// Largest quota-failover proxy distributions.
    pub top_failover_proxies: Vec<UsageMetricsDimensionView>,
    /// Largest downstream-disconnect account distributions.
    pub top_disconnect_accounts: Vec<UsageMetricsDimensionView>,
    /// Largest downstream-disconnect proxy distributions.
    pub top_disconnect_proxies: Vec<UsageMetricsDimensionView>,
    /// Non-OK status-code distribution.
    pub non_ok_status_codes: Vec<UsageMetricsStatusCodeView>,
}

/// Query for API-side Kiro latency routing weights.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KiroLatencyRankingQuery {
    /// Physical usage-event source.
    pub source: UsageEventSource,
    /// Inclusive lower timestamp bound in Unix milliseconds.
    pub start_ms: i64,
    /// Exclusive upper timestamp bound in Unix milliseconds.
    pub end_ms: i64,
}

/// One latency row grouped by Kiro account or proxy.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct KiroLatencyRankingRow {
    /// Stable grouping key.
    pub key: String,
    /// Human-readable label.
    pub label: String,
    /// Account name when this row represents an account.
    pub account_name: Option<String>,
    /// Proxy config id when known.
    pub proxy_config_id: Option<String>,
    /// Proxy config name when known.
    pub proxy_config_name: Option<String>,
    /// Proxy URL when known.
    pub proxy_url: Option<String>,
    /// Proxy source (`fixed`, `binding`, `none`, ...).
    pub proxy_source: Option<String>,
    /// Samples carrying first-token timing.
    pub first_token_samples: u64,
    /// Average first-token latency in milliseconds.
    pub avg_first_token_ms: Option<f64>,
    /// Maximum first-token latency in milliseconds.
    pub max_first_token_ms: Option<i64>,
}

/// Compact Kiro latency routing snapshot for one recent window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct KiroLatencyRankingSnapshot {
    /// Generation timestamp in Unix milliseconds.
    pub generated_at_ms: i64,
    /// Inclusive lower timestamp bound in Unix milliseconds.
    pub start_ms: i64,
    /// Exclusive upper timestamp bound in Unix milliseconds.
    pub end_ms: i64,
    /// Effective usage source.
    pub source: UsageEventSource,
    /// Total first-token samples across the snapshot.
    pub first_token_samples: u64,
    /// Global average first-token latency in milliseconds.
    pub avg_first_token_ms: Option<f64>,
    /// Account latency rows. This is intentionally full, not top-N.
    pub accounts: Vec<KiroLatencyRankingRow>,
    /// Proxy latency rows. This is intentionally full, not top-N.
    pub proxies: Vec<KiroLatencyRankingRow>,
}

#[cfg(test)]
mod tests {
    use super::UsageRollupBatch;
    use crate::{
        provider::{ProtocolFamily, ProviderType},
        usage::{UsageEvent, UsageStreamDetails, UsageTiming},
    };

    #[test]
    fn codex_fallback_tokens_remain_observable_without_source_key_or_account_cost() {
        let source = UsageEvent {
            provider_type: ProviderType::Codex,
            key_id: "codex-key".into(),
            account_name: Some("fallback:cursor".into()),
            input_uncached_tokens: 12,
            input_cached_tokens: 8,
            output_tokens: 3,
            billable_tokens: 0,
            routing_diagnostics_json: Some(r#"{"billing_scope":"fallback_observation"}"#.into()),
            ..Default::default()
        };
        let provider = UsageEvent {
            provider_type: ProviderType::Cursor,
            key_id: "managed-service-key".into(),
            account_name: Some("cursor-account".into()),
            billable_tokens: 15,
            routing_diagnostics_json: Some(r#"{"billing_scope":"provider_cost"}"#.into()),
            ..source.clone()
        };
        let batch = UsageRollupBatch::from_usage_events("fallback".into(), None, 1, &[
            source.clone(),
            provider,
        ])
        .expect("batch");
        let delta = batch
            .deltas
            .iter()
            .find(|d| d.key_id == "codex-key")
            .expect("source");
        assert_eq!(
            (
                delta.input_uncached_tokens,
                delta.input_cached_tokens,
                delta.output_tokens,
                delta.billable_tokens
            ),
            (0, 0, 0, 0)
        );
        assert_eq!(batch.account_model_deltas.len(), 1);
        assert_eq!(batch.account_model_deltas[0].provider_type, "cursor");
        assert_eq!(batch.account_model_deltas[0].billable_tokens, 15);
        assert_eq!(source.output_tokens, 3);
        // Unmarked historical records and primary Codex usage retain their policy.
        let primary = UsageEvent {
            routing_diagnostics_json: None,
            billable_tokens: 15,
            ..source
        };
        assert_eq!(
            super::KeyUsageRollupDelta::from_usage_event(&primary)
                .expect("primary")
                .billable_tokens,
            15
        );
    }

    #[test]
    fn complete_request_replay_preserves_attempt_costs_and_counts_one_request() {
        let native = UsageEvent {
            provider_type: ProviderType::Codex,
            key_id: "source".into(),
            model: Some("gpt-6-astra".into()),
            account_name: Some("native-a".into()),
            created_at_ms: 100,
            input_uncached_tokens: 280_000,
            output_tokens: 20,
            billable_tokens: 280_020,
            ..Default::default()
        };
        let next_native = UsageEvent {
            account_name: Some("native-b".into()),
            created_at_ms: 200,
            input_uncached_tokens: 100,
            output_tokens: 30,
            billable_tokens: 130,
            ..native.clone()
        };
        let fallback = UsageEvent {
            account_name: Some("fallback:cursor".into()),
            created_at_ms: 300,
            input_uncached_tokens: 800,
            output_tokens: 50,
            billable_tokens: 0,
            routing_diagnostics_json: Some(r#"{"billing_scope":"fallback_observation"}"#.into()),
            ..native.clone()
        };
        let before = UsageRollupBatch::from_usage_events("before".into(), None, 400, &[
            native,
            next_native,
            fallback.clone(),
        ])
        .expect("original accounting");
        let accounting = super::RequestUsageAccounting {
            key: before.deltas[0].clone(),
            accounts: before.account_model_deltas.clone(),
        };
        let request = UsageEvent {
            event_id: "one-request".into(),
            input_uncached_tokens: 280_900,
            output_tokens: 100,
            billable_tokens: 280_150,
            routing_diagnostics_json: Some(
                serde_json::json!({"billing_scope":"request", "request_accounting":accounting})
                    .to_string(),
            ),
            ..fallback
        };
        let replayed = UsageRollupBatch::from_usage_events(
            "after".into(),
            None,
            400,
            std::slice::from_ref(&request),
        )
        .expect("replay");
        assert_eq!(replayed.source_event_count, 1);
        assert_eq!(replayed.deltas, before.deltas);
        assert_eq!(replayed.account_model_deltas, before.account_model_deltas);
        assert_eq!(replayed.account_model_deltas.len(), 2);
        assert_ne!(
            replayed.account_model_deltas[0].pricing_tier,
            replayed.account_model_deltas[1].pricing_tier
        );
        assert_eq!(replayed.last_used_at_ms_counts.len(), 1);
        assert_eq!(replayed.last_used_at_ms_counts[0].count, 1);
        let mismatched = UsageEvent {
            key_id: "another-key".into(),
            ..request
        };
        assert!(
            UsageRollupBatch::from_usage_events("bad".into(), None, 400, &[mismatched]).is_err()
        );
    }

    #[test]
    fn background_usage_counts_account_tokens_without_key_quota_or_missing_key_delta() {
        let event = UsageEvent {
            account_name: Some("collector-account".into()),
            model: Some("gpt-6-astra".into()),
            input_uncached_tokens: 12,
            input_cached_tokens: 8,
            output_tokens: 3,
            ..Default::default()
        };
        let batch = UsageRollupBatch::from_usage_events("background".into(), None, 1, &[event])
            .expect("batch");
        assert!(batch.deltas.is_empty());
        assert!(batch.last_used_at_ms_counts.is_empty());
        assert_eq!(batch.source_event_count, 1);
        assert_eq!(batch.account_model_deltas.len(), 1);
        assert_eq!(batch.account_model_deltas[0].input_uncached_tokens, 12);
        assert_eq!(batch.account_model_deltas[0].input_cached_tokens, 8);
        assert_eq!(batch.account_model_deltas[0].output_tokens, 3);
    }

    #[test]
    fn rollup_treats_malformed_credit_as_missing_without_dropping_batch() {
        let events = vec![
            test_usage_event("evt-bad-credit", 100, Some("not-a-number"), false),
            test_usage_event("evt-good-credit", 200, Some("0.5"), false),
        ];

        let batch = UsageRollupBatch::from_usage_events(
            "batch-credit".to_string(),
            Some("node-test".to_string()),
            300,
            &events,
        )
        .expect("aggregate usage rollup");

        assert_eq!(batch.deltas.len(), 1);
        let delta = &batch.deltas[0];
        assert_eq!(delta.credit_total, 0.5);
        assert_eq!(delta.credit_missing_events, 1);
        assert_eq!(delta.last_used_at_ms, Some(200));
        assert_eq!(batch.last_used_at_ms_counts.len(), 2);
        assert_eq!(batch.last_used_at_ms_counts[0].last_used_at_ms, 100);
        assert_eq!(batch.last_used_at_ms_counts[1].last_used_at_ms, 200);
        assert_eq!(batch.account_model_deltas.len(), 1);
        let account_delta = &batch.account_model_deltas[0];
        assert_eq!(account_delta.provider_type, "kiro");
        assert_eq!(account_delta.account_name, "acct-1");
        assert_eq!(account_delta.model, "claude");
        assert_eq!(account_delta.input_uncached_tokens, 20);
        assert_eq!(account_delta.input_cached_tokens, 2);
        assert_eq!(account_delta.output_tokens, 4);
        assert_eq!(account_delta.last_used_at_ms, Some(200));
    }

    #[test]
    fn rollup_treats_non_finite_credit_as_missing() {
        let event = test_usage_event("evt-nan-credit", 100, Some("NaN"), false);

        let delta = super::KeyUsageRollupDelta::from_usage_event(&event).expect("usage delta");

        assert_eq!(delta.credit_total, 0.0);
        assert_eq!(delta.credit_missing_events, 1);
    }

    fn test_usage_event(
        event_id: &str,
        created_at_ms: i64,
        credit_usage: Option<&str>,
        credit_usage_missing: bool,
    ) -> UsageEvent {
        UsageEvent {
            event_id: event_id.to_string(),
            created_at_ms,
            provider_type: ProviderType::Kiro,
            protocol_family: ProtocolFamily::Anthropic,
            key_id: "key-usage".to_string(),
            key_name: "runtime".to_string(),
            account_name: Some("acct-1".to_string()),
            account_group_id_at_event: None,
            route_strategy_at_event: None,
            request_method: "POST".to_string(),
            request_url: "/v1/messages".to_string(),
            endpoint: "/v1/messages".to_string(),
            model: Some("claude".to_string()),
            mapped_model: Some("claude".to_string()),
            status_code: 200,
            request_body_bytes: Some(1),
            quota_failover_count: 0,
            retry: Default::default(),
            routing_diagnostics_json: None,
            input_uncached_tokens: 10,
            input_cached_tokens: 1,
            output_tokens: 2,
            billable_tokens: 12,
            credit_usage: credit_usage.map(str::to_string),
            usage_missing: false,
            credit_usage_missing,
            client_ip: "127.0.0.1".to_string(),
            ip_region: "local".to_string(),
            request_headers_json: "{}".to_string(),
            upstream_request: Default::default(),
            last_message_content: None,
            client_request_body_json: None,
            upstream_request_body_json: None,
            full_request_json: None,
            error_message: None,
            error_body: None,
            error_class: None,
            session_blocked: false,
            response_image_count: None,
            response_body: None,
            timing: UsageTiming::default(),
            stream: UsageStreamDetails::default(),
        }
    }

    #[test]
    fn astra_pricing_buckets_use_raw_context_and_actual_tier_without_changing_quota() {
        let mut event = test_usage_event("astra", 1, None, false);
        event.provider_type = ProviderType::Codex;
        event.mapped_model = Some("gpt-6-astra".to_string());
        event.input_uncached_tokens = 172_000;
        event.input_cached_tokens = 100_000;
        event.routing_diagnostics_json = Some(serde_json::json!({"codex_usage": {"cache_write_input_tokens": 20_000, "service_tier": "priority"}}).to_string());
        let standard_context = super::AccountModelUsageRollupDelta::from_usage_event(&event)
            .expect("valid account pricing fixture");
        assert_eq!(standard_context.pricing_tier, "priority");
        assert_eq!(standard_context.cache_write_input_tokens, 20_000);
        event.input_uncached_tokens += 1;
        let long_context = super::AccountModelUsageRollupDelta::from_usage_event(&event)
            .expect("valid account pricing fixture");
        assert_eq!(long_context.pricing_tier, "long_context_priority");
        event.routing_diagnostics_json =
            Some(serde_json::json!({"codex_usage": {"service_tier": "flex"}}).to_string());
        assert_eq!(
            super::AccountModelUsageRollupDelta::from_usage_event(&event)
                .expect("valid account pricing fixture")
                .pricing_tier,
            "long_context_flex"
        );
        event.routing_diagnostics_json =
            Some(serde_json::json!({"codex_usage":{"service_tier":"ultrafast"}}).to_string());
        assert_eq!(
            super::AccountModelUsageRollupDelta::from_usage_event(&event)
                .expect("valid protocol regression fixture")
                .pricing_tier,
            "long_context_ultrafast"
        );
        event.input_uncached_tokens = 100;
        assert_eq!(
            super::AccountModelUsageRollupDelta::from_usage_event(&event)
                .expect("valid protocol regression fixture")
                .pricing_tier,
            "ultrafast"
        );
        event.mapped_model = Some("gpt-5.6-sol".to_string());
        assert_eq!(
            super::AccountModelUsageRollupDelta::from_usage_event(&event)
                .expect("valid account pricing fixture")
                .pricing_tier,
            "ultrafast"
        );
        assert_eq!(event.billable_tokens, 12);
    }

    #[test]
    fn gpt6_sol_and_luna_use_the_published_tier_and_long_context_buckets() {
        for model in ["gpt-6.1-sol", "gpt-6-sol", "gpt-6-luna"] {
            let mut event = test_usage_event(model, 1, None, false);
            event.provider_type = ProviderType::Codex;
            event.mapped_model = Some(model.to_string());
            event.input_uncached_tokens = 272_000;
            event.input_cached_tokens = 0;
            event.routing_diagnostics_json =
                Some(serde_json::json!({"codex_usage": {"service_tier": "flex"}}).to_string());
            let tier = |event: &UsageEvent| {
                super::AccountModelUsageRollupDelta::from_usage_event(event)
                    .expect("valid account pricing fixture")
                    .pricing_tier
            };
            assert_eq!(tier(&event), "flex", "model={model}");
            event.input_cached_tokens = 1;
            assert_eq!(tier(&event), "long_context_flex", "model={model}");
            event.routing_diagnostics_json = None;
            assert_eq!(tier(&event), "long_context_standard", "model={model}");
        }
    }

    #[test]
    fn rollup_keeps_astra_tiers_separate_but_key_quota_combined() {
        let mut event = test_usage_event("astra", 1, None, false);
        event.provider_type = ProviderType::Codex;
        event.mapped_model = Some("gpt-6-astra".to_string());
        let mut priority = event.clone();
        priority.routing_diagnostics_json = Some(serde_json::json!({"codex_usage": {"service_tier": "priority", "cache_write_input_tokens": 4}}).to_string());
        let batch = UsageRollupBatch::from_usage_events("astra-batch".into(), None, 1, &[
            event,
            priority.clone(),
            priority,
        ])
        .expect("valid account pricing fixture");
        assert_eq!(batch.deltas.len(), 1);
        assert_eq!(batch.deltas[0].billable_tokens, 36);
        assert_eq!(batch.account_model_deltas.len(), 2);
        let priority = batch
            .account_model_deltas
            .iter()
            .find(|delta| delta.pricing_tier == "priority")
            .expect("valid account pricing fixture");
        assert_eq!(priority.cache_write_input_tokens, 8);
        assert_eq!(priority.input_uncached_tokens, 20);
    }
}
