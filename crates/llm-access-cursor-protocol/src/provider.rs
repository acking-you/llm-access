use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::{Arc, Mutex},
    time::Instant,
};

use async_trait::async_trait;
use axum::response::Response;
use llm_access_core::{
    store::{CursorUpstream, ProviderProxyConfig},
    usage::{ModerationFallbackTrace, UsageTiming, UsageUpstreamRequest},
};

use crate::{anthropic::schema::MessagesRequest, monitor::MonitorHandle};

/// JSON body already buffered and validated by the shared llm-access policy
/// boundary. Protocol handlers reuse it instead of reading and parsing the
/// reconstructed Axum body a second time.
#[derive(Debug, Clone)]
pub struct PreparedJsonRequest {
    /// Exact validated request bytes used for logging and upstream conversion.
    pub bytes: bytes::Bytes,
    /// Parsed JSON used by moderation and protocol dispatch.
    pub value: serde_json::Value,
}

#[async_trait]
pub trait Provider: Send + Sync {
    fn name(&self) -> &'static str;
    fn supported_models(&self) -> Vec<String>;
    async fn handle_messages(&self, body: MessagesRequest, ctx: RequestContext) -> Response;
    async fn handle_count_tokens(&self, body: MessagesRequest, ctx: RequestContext) -> Response;
    async fn handle_responses(
        &self,
        body: serde_json::Value,
        model: String,
        ctx: RequestContext,
        _headers: http::HeaderMap,
    ) -> Response {
        let mut messages = match crate::openai::responses_to_messages(&body) {
            Ok(messages) => messages,
            Err(error) => {
                return crate::anthropic::json_error(
                    http::StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    error.to_string(),
                );
            },
        };
        messages.model = Some(model.clone());
        let functions = crate::openai::request::prepare_cursor_functions(
            &mut messages,
            body.get("tool_choice"),
        );
        crate::server::responses::wrap_anthropic_as_responses_with_functions(
            self.handle_messages(messages, ctx).await,
            &model,
            functions,
        )
        .await
    }
}

/// One Cursor-gateway credential admitted by the shared control plane.
///
/// This deliberately contains no key/group policy. Those rules are evaluated
/// by the outer service before the protocol crate sees a request.
#[derive(Clone, PartialEq, Eq)]
pub struct CursorCredential {
    /// Provider-specific transport that owns the credential format.
    pub upstream: CursorUpstream,
    /// Stable account name used by usage and account-scoped runtime state.
    pub account_name: String,
    /// Team selected during browser OAuth pairing.
    pub selected_team_id: Option<i64>,
    /// Cursor access bearer.
    pub access_token: String,
    /// Optional refresh token.
    pub refresh_token: Option<String>,
    /// Optional Cursor API key carried by legacy credential exports.
    pub api_key: Option<String>,
    /// Box-issued renewal credential for Grok Bot inference; separate from
    /// OAuth.
    pub grok_bot_inference_renewal_credential: Option<String>,
    /// Access-token expiry in Unix milliseconds when the bearer is a JWT.
    pub expires_at_ms: Option<u64>,
    /// Canonical OIDC issuer used by Grok refresh.
    pub issuer: Option<String>,
    /// OAuth client id used by Grok refresh.
    pub client_id: Option<String>,
    /// Optional account-specific proxy resolved by the shared proxy policy.
    pub proxy: Option<ProviderProxyConfig>,
}

impl fmt::Debug for CursorCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CursorCredential")
            .field("upstream", &self.upstream)
            .field("account_name", &self.account_name)
            .field("has_access_token", &!self.access_token.is_empty())
            .field("has_refresh_token", &self.refresh_token.is_some())
            .field("has_api_key", &self.api_key.is_some())
            .field(
                "has_grok_bot_inference_credential",
                &self.grok_bot_inference_renewal_credential.is_some(),
            )
            .field("expires_at_ms", &self.expires_at_ms)
            .field("issuer", &self.issuer)
            .field("client_id", &self.client_id)
            .field("proxy_configured", &self.proxy.is_some())
            .finish()
    }
}

/// Opaque permit retained for the lifetime of a managed request/account.
///
/// The concrete llm-access service stores its shared concurrency permit here;
/// the protocol layer only needs drop-based lifetime semantics.
pub trait CursorRequestLease: Send + Sync {}

impl<T> CursorRequestLease for T where T: Send + Sync {}

/// Provider-neutral inbound metadata retained for shared usage accounting.
///
/// The outer llm-access boundary owns extraction because it sees the original
/// authenticated request. Protocol adapters only carry the normalized values
/// through their terminal lifecycle event.
#[derive(Debug, Clone, Default)]
pub struct ManagedRequestMetadata {
    /// Predetermined durable event id for an authenticated internal request.
    pub usage_event_id: Option<String>,
    /// Parent/child moderation fallback identity for trusted internal hops.
    pub moderation_fallback: Option<ModerationFallbackTrace>,
    /// Operator-facing URL reconstructed from trusted reverse-proxy headers.
    pub request_url: String,
    /// Client IP resolved with the same helper as the main llm-access API.
    pub client_ip: String,
    /// Stable JSON snapshot of the inbound request headers.
    pub request_headers_json: String,
    /// Buffered request size once the policy boundary has read the body.
    pub request_body_bytes: Option<i64>,
    /// Request entry instant captured before authentication.
    pub started_at: Option<Instant>,
    /// First-class timing columns supported by the shared usage schema.
    pub timing: UsageTiming,
    /// Additional named phases retained in routing diagnostics.
    pub phase_ms: BTreeMap<String, i64>,
    /// Whether this key opted into heavyweight request/response payload
    /// capture. The outer service resolves the provider-specific key flags;
    /// protocol adapters only honor the resulting request-local decision.
    pub full_request_logging_enabled: bool,
    /// Exact validated client JSON body when full request logging is enabled.
    pub client_request_body_json: Option<String>,
    /// Canonical full request body shown by the usage inspector.
    pub full_request_json: Option<String>,
    /// Exact upstream JSON body when the selected transport uses JSON.
    pub upstream_request_body_json: Option<String>,
    /// Safe metadata for the final upstream request.
    pub upstream_request: UsageUpstreamRequest,
    /// Latest user content retained for the compact usage list.
    pub last_message_content: Option<String>,
}

/// Account-entitled model ids supplied by the managed service's local
/// dispatch snapshot. The protocol crate merges these with its stable aliases
/// when serving `/v1/models` without reaching the control database.
#[derive(Debug, Clone, Default)]
pub struct ManagedModelCatalog {
    /// Exact model id and owning transport (`cursor` or `grok`).
    pub models: Arc<[(String, String)]>,
}

/// A credential together with its already-admitted account-policy lease.
#[derive(Clone)]
pub struct CursorAccountSelection {
    /// Selected managed credential.
    pub credential: CursorCredential,
    /// Opaque account permit. Dropping the final clone releases the permit.
    pub lease: Arc<dyn CursorRequestLease>,
}

impl fmt::Debug for CursorAccountSelection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CursorAccountSelection")
            .field("account_name", &self.credential.account_name)
            .finish_non_exhaustive()
    }
}

/// Failure returned while applying shared account policy to a Cursor route.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CursorAccountPoolError {
    /// HTTP status that best represents the policy failure.
    pub status: u16,
    /// Safe client-facing message.
    pub message: String,
    /// Optional retry delay in seconds.
    pub retry_after_secs: Option<u64>,
}

/// Request-local view over shared llm-access Cursor accounts.
///
/// Candidate ordering is Cursor-specific; persistence, groups, account state,
/// proxy resolution, RPM, and concurrency remain owned by the shared control
/// plane and are exposed through this narrow boundary.
#[async_trait]
pub trait CursorAccountPool: Send + Sync {
    /// Return request-eligible candidates for one provider-specific adapter.
    /// The adapter owns ordering and failover selection after this filter.
    fn candidates(&self, upstream: CursorUpstream) -> Vec<CursorCredential>;

    /// Last provider-advertised account catalog. Missing is unknown, not
    /// evidence that another transport can serve the requested model.
    fn model_catalog(&self, account_name: &str) -> Option<Arc<[String]>>;

    /// Acquire the shared account-policy permit for one candidate.
    fn try_acquire(
        &self,
        account_name: &str,
    ) -> Result<Arc<dyn CursorRequestLease>, CursorAccountPoolError>;

    /// Refresh one rejected credential and persist it through the shared
    /// account store. `None` means no refresh credential was available.
    async fn refresh(
        &self,
        account_name: &str,
        rejected_access_token: &str,
    ) -> Result<Option<CursorCredential>, CursorAccountPoolError>;
}

#[derive(Debug, Default)]
struct CursorSelectionState {
    current: Option<CursorAccountSelection>,
    attempted_accounts: BTreeSet<String>,
    swaps: u32,
}

/// Shared key/group route policy captured when the request is admitted.
#[derive(Debug, Clone)]
pub struct ManagedRouteMetadata {
    /// Stable key id used by usage and moderation.
    pub key_id: String,
    /// Operator-facing key name.
    pub key_name: String,
    /// Account group captured when candidates were resolved.
    pub account_group_id_at_event: Option<String>,
    /// Effective route strategy captured when candidates were resolved.
    pub route_strategy_at_event: String,
    /// Whether this key route enables keyword moderation.
    pub moderation_enabled: bool,
}

/// Shared key/route metadata and request-local Cursor selection state.
#[derive(Clone)]
pub struct ManagedCursorContext {
    /// Key/group policy evaluated by the shared llm-access control plane.
    pub route: ManagedRouteMetadata,
    /// Inbound metadata copied into the shared usage record.
    pub request_metadata: ManagedRequestMetadata,
    pool: Arc<dyn CursorAccountPool>,
    /// Keeps the shared key-level request permit alive through streaming.
    _key_lease: Arc<dyn CursorRequestLease>,
    selection: Arc<Mutex<CursorSelectionState>>,
    model_filter: Option<(String, Option<String>)>,
    require_advertised_model: bool,
}

impl fmt::Debug for ManagedCursorContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ManagedCursorContext")
            .field("route", &self.route)
            .finish_non_exhaustive()
    }
}

impl ManagedCursorContext {
    /// Build one request-local managed context after key admission.
    pub fn new(
        route: ManagedRouteMetadata,
        request_metadata: ManagedRequestMetadata,
        pool: Arc<dyn CursorAccountPool>,
        key_lease: Arc<dyn CursorRequestLease>,
    ) -> Self {
        Self {
            route,
            request_metadata,
            pool,
            _key_lease: key_lease,
            selection: Arc::new(Mutex::new(CursorSelectionState::default())),
            model_filter: None,
            require_advertised_model: false,
        }
    }

    /// Snapshot request-eligible candidates.
    pub fn candidates(&self, upstream: CursorUpstream) -> Vec<CursorCredential> {
        self.pool
            .candidates(upstream)
            .into_iter()
            .filter(|candidate| match self.model_available(candidate) {
                Some(available) => available,
                None => !self.require_advertised_model,
            })
            .collect()
    }

    /// Apply request-model eligibility without querying storage.
    pub fn with_model(mut self, model: &str, effort: Option<String>) -> Self {
        self.model_filter = Some((model.to_string(), effort));
        self
    }

    pub(crate) fn has_advertised_model(&self, upstream: CursorUpstream) -> bool {
        self.candidates(upstream)
            .iter()
            .any(|candidate| self.model_available(candidate) == Some(true))
    }

    fn model_available(&self, candidate: &CursorCredential) -> Option<bool> {
        // Cursor's Agent catalog does not define Bot inference entitlement.
        // Explicit Bot requests are validated by InferenceService itself.
        if candidate.upstream == CursorUpstream::GrokBot {
            return None;
        }
        let (model, effort) = self.model_filter.as_ref()?;
        let catalog = self.pool.model_catalog(&candidate.account_name)?;
        let model = crate::registry::normalize_incoming_model(model);
        let wire = match candidate.upstream {
            CursorUpstream::Cursor => {
                let model = crate::providers::cursor::model::apply_effort_to_cursor_model(
                    &model,
                    effort.as_deref(),
                );
                crate::providers::cursor::model::resolve_cursor_model(&model)
                    .ok()?
                    .model_id
            },
            CursorUpstream::GrokBot => return None,
            CursorUpstream::Grok => model.strip_prefix("grok:").unwrap_or(&model).to_string(),
            CursorUpstream::Antigravity => {
                let model = model.strip_prefix("antigravity:").unwrap_or(&model);
                model.strip_prefix("models/").unwrap_or(model).to_string()
            },
        };
        Some(catalog.iter().any(|id| id == &wire))
    }

    /// A transport is visited at most once by the outer dispatcher. Retain
    /// attempted account identities, but release the old permit and give the
    /// new transport its own bounded account-failover budget.
    pub(crate) fn next_transport(&self) -> Self {
        let mut next = self.clone();
        next.require_advertised_model = true;
        let attempted_accounts = self.attempted_accounts();
        self.selection
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .current = None;
        next.selection = Arc::new(Mutex::new(CursorSelectionState {
            attempted_accounts,
            ..CursorSelectionState::default()
        }));
        next
    }

    /// Acquire and remember one candidate unless another selection won the
    /// request-local race first.
    pub fn select_initial(
        &self,
        candidate: CursorCredential,
    ) -> Result<CursorAccountSelection, CursorAccountPoolError> {
        if let Some(current) = self.current_selection() {
            return Ok(current);
        }
        let lease = self.pool.try_acquire(&candidate.account_name)?;
        let selection = CursorAccountSelection {
            credential: candidate,
            lease,
        };
        let mut state = self
            .selection
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if let Some(current) = state.current.as_ref() {
            return Ok(current.clone());
        }
        state
            .attempted_accounts
            .insert(selection.credential.account_name.clone());
        state.current = Some(selection.clone());
        Ok(selection)
    }

    /// Replace the current selection after an account-scoped upstream error.
    pub fn select_failover(
        &self,
        candidate: CursorCredential,
        max_swaps: u32,
    ) -> Result<Option<CursorAccountSelection>, CursorAccountPoolError> {
        {
            let state = self
                .selection
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            if state.swaps >= max_swaps
                || state.attempted_accounts.contains(&candidate.account_name)
            {
                return Ok(None);
            }
        }
        let lease = self.pool.try_acquire(&candidate.account_name)?;
        let selection = CursorAccountSelection {
            credential: candidate,
            lease,
        };
        let mut state = self
            .selection
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if state.swaps >= max_swaps
            || state
                .attempted_accounts
                .contains(&selection.credential.account_name)
        {
            return Ok(None);
        }
        state.swaps = state.swaps.saturating_add(1);
        state
            .attempted_accounts
            .insert(selection.credential.account_name.clone());
        state.current = Some(selection.clone());
        Ok(Some(selection))
    }

    /// Current selected account and permit.
    pub fn current_selection(&self) -> Option<CursorAccountSelection> {
        self.selection
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .current
            .clone()
    }

    /// Account names already attempted by this logical request.
    pub fn attempted_accounts(&self) -> BTreeSet<String> {
        self.selection
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .attempted_accounts
            .clone()
    }

    /// Refresh and atomically replace the current credential while retaining
    /// the same account-policy permit.
    pub async fn refresh_current(
        &self,
        rejected_access_token: &str,
    ) -> Result<Option<CursorCredential>, CursorAccountPoolError> {
        let Some(current) = self.current_selection() else {
            return Ok(None);
        };
        let account_name = current.credential.account_name.clone();
        let Some(refreshed) = self
            .pool
            .refresh(&account_name, rejected_access_token)
            .await?
        else {
            return Ok(None);
        };
        let mut state = self
            .selection
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if let Some(selection) = state.current.as_mut()
            && selection.credential.account_name == account_name
            && selection.credential.access_token == rejected_access_token
        {
            selection.credential = refreshed.clone();
        }
        Ok(Some(refreshed))
    }
}

#[derive(Debug, Clone, Default)]
pub struct ClaudeCodeAgentHeaders {
    /// `x-claude-code-agent-id` (URL-encoded). Nested agents only.
    pub agent_id: Option<String>,
    /// `x-claude-code-parent-agent-id` (URL-encoded). Nested agents only.
    pub parent_agent_id: Option<String>,
    /// `x-app` (`cli` / `cli-bg`). Logging only, not used for routing.
    pub app: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RequestContext {
    pub req_id: String,
    /// Stable client operation id, currently `x-grok-req-id`.
    /// Unlike `req_id`, this survives HTTP retries of the same logical turn.
    pub client_request_id: Option<String>,
    /// Anthropic SDK helper marker (`x-stainless-helper`).  Claude Code uses
    /// the `compaction` value for its ToolRunner/server-side compaction path;
    /// preserve it alongside the parsed request so providers can keep that
    /// operation on an isolated summary-only lane.
    pub stainless_helper: Option<String>,
    pub session_id: Option<String>,
    pub provider: String,
    pub monitor: Option<MonitorHandle>,
    /// Shared llm-access key/account context for managed Cursor requests.
    pub managed_cursor: Option<ManagedCursorContext>,
    /// Nested-agent headers from Claude Code. Same session id as the parent.
    pub claude_code: ClaudeCodeAgentHeaders,
    /// `/v1/responses` must not commit Anthropic SSE before live open, or
    /// grok-build maps a later `response.failed` to HTTP 500 and retries.
    pub hold_http_until_live_open: bool,
}

#[cfg(test)]
mod tests {
    use llm_access_core::store::CursorUpstream;

    use super::CursorCredential;

    #[test]
    fn credential_debug_output_redacts_secret_material() {
        let credential = CursorCredential {
            selected_team_id: None,
            upstream: CursorUpstream::Cursor,
            account_name: "cursor-a".into(),
            access_token: "access-secret".into(),
            refresh_token: Some("refresh-secret".into()),
            api_key: Some("api-secret".into()),
            grok_bot_inference_renewal_credential: Some("bot-renewal-secret".into()),
            expires_at_ms: Some(1),
            issuer: None,
            client_id: None,
            proxy: None,
        };

        let rendered = format!("{credential:?}");
        assert!(rendered.contains("has_access_token: true"));
        for secret in ["access-secret", "refresh-secret", "api-secret", "bot-renewal-secret"] {
            assert!(!rendered.contains(secret));
        }
    }
}
