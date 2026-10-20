use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use async_trait::async_trait;
use axum::response::Response;
use llm_access_core::{
    store::{ManagedAccountProvider, ProviderProxyConfig},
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
    fn error_policy(&self) -> crate::error_policy::ErrorPolicy {
        Default::default()
    }
    /// Whether another account can recover this explicit provider rejection.
    /// Providers may recognize account-scoped permission errors while keeping
    /// ordinary request/model permission failures terminal for the account
    /// pool.
    fn account_retryable_error(&self, status: u16, _message: &str) -> bool {
        crate::error_policy::account_retryable_status(status)
    }
    fn supported_models(&self) -> Vec<String>;
    /// Provider-owned opaque reasoning formats that can be replayed natively.
    /// Unrecognized formats still follow the request's cross-provider policy.
    fn native_reasoning_prefixes(&self) -> &'static [&'static str] {
        &[]
    }
    /// Provider-owned custom-tool events that must remain native history items.
    /// Explicitly declared client tools always retain their client contract.
    fn native_custom_tool_prefixes(&self) -> &'static [&'static str] {
        &[]
    }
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
                return crate::anthropic::error::request_conversion_error(error);
            },
        };
        messages.model = Some(model.clone());
        let functions = crate::openai::request::prepare_client_functions(
            &mut messages,
            body.get("tool_choice"),
        );
        drop(body);
        let mut response = self.handle_messages(messages, ctx).await;
        response.extensions_mut().insert(self.error_policy());
        crate::server::responses::wrap_anthropic_as_responses_with_functions(
            response, &model, functions,
        )
        .await
    }
}

/// One managed credential admitted by the shared control plane.
///
/// This deliberately contains no key/group policy. Those rules are evaluated
/// by the outer service before the protocol crate sees a request.
#[derive(Clone, PartialEq, Eq)]
pub struct ManagedCredential {
    /// Provider-specific transport that owns the credential format.
    pub upstream: ManagedAccountProvider,
    /// Stable account name used by usage and account-scoped runtime state.
    pub account_name: String,
    /// Team selected during browser OAuth pairing.
    pub selected_team_id: Option<i64>,
    /// Provider access bearer.
    pub access_token: String,
    /// Optional refresh token.
    pub refresh_token: Option<String>,
    /// Optional provider API key carried by legacy credential exports.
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

impl fmt::Debug for ManagedCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ManagedCredential")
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
pub trait ManagedRequestLease: Send + Sync {}

impl<T> ManagedRequestLease for T where T: Send + Sync {}

/// Provider-neutral inbound metadata retained for shared usage accounting.
///
/// The outer llm-access boundary owns extraction because it sees the original
/// authenticated request. Protocol adapters only carry the normalized values
/// through their terminal lifecycle event.
#[derive(Debug, Clone, Default)]
pub struct ManagedRequestMetadata {
    /// Usage producer reservation retained by completion until durable write.
    pub usage_reservation: Option<Arc<dyn llm_access_core::store::UsageRequestLease>>,
    /// Authenticated source-key effort, retained through model/account
    /// failover.
    pub key_reasoning_effort: Option<llm_access_core::store::KeyReasoningEffort>,
    /// Authenticated source-key reasoning mode retained through failover.
    pub key_reasoning_mode: llm_access_core::store::KeyReasoningMode,
    /// Authenticated per-account upstream HTTP header deadline. It never
    /// bounds the account pool or the response body generation time.
    pub upstream_headers_timeout: Option<Duration>,
    /// Ordered alternative models authorized by the source key for this
    /// Antigravity channel. Public headers cannot supply this policy.
    pub account_model_fallbacks: Vec<String>,
    /// Managed-provider cache estimate, in basis points, captured from the
    /// authenticated key policy and shared by Cursor and Antigravity.
    pub cursor_cache_hit_rate_bps: u16,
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
    /// Client instruction cleanup performed at JSON ingress, before routing.
    pub client_instruction_normalization: llm_access_core::client_instructions::Normalization,
    /// Whether this key opted into heavyweight request/response payload
    /// capture. The outer service resolves the provider-specific key flags;
    /// protocol adapters only honor the resulting request-local decision.
    pub full_request_logging_enabled: bool,
    /// Exact validated client JSON body when full request logging is enabled.
    pub client_request_body_json: Option<llm_access_core::usage::UsageBody>,
    /// Canonical full request body shown by the usage inspector.
    pub full_request_json: Option<llm_access_core::usage::UsageBody>,
    /// Exact upstream JSON body when the selected transport uses JSON.
    pub upstream_request_body_json: Option<llm_access_core::usage::UsageBody>,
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
    /// Exact model id and owning transport.
    pub models: Arc<[(String, String)]>,
}

/// A credential together with its already-admitted account-policy lease.
#[derive(Clone)]
pub struct ManagedAccountSelection {
    /// Selected managed credential.
    pub credential: ManagedCredential,
    /// Opaque account permit. Dropping the final clone releases the permit.
    pub lease: Arc<dyn ManagedRequestLease>,
}

impl fmt::Debug for ManagedAccountSelection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ManagedAccountSelection")
            .field("account_name", &self.credential.account_name)
            .finish_non_exhaustive()
    }
}

/// Failure returned while applying shared account policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedAccountPoolError {
    /// HTTP status that best represents the policy failure.
    pub status: u16,
    /// Safe client-facing message.
    pub message: String,
    /// Optional retry delay in seconds.
    pub retry_after_secs: Option<u64>,
}

/// Request-local view over scoped managed accounts.
///
/// Candidate ordering is provider-owned; persistence, groups, account state,
/// proxy resolution, RPM, and concurrency remain owned by the shared control
/// plane and are exposed through this narrow boundary.
#[async_trait]
pub trait ManagedAccountPool: Send + Sync {
    /// Independent allowance of this exact account/model; absent means unknown.
    fn model_quota(
        &self,
        _account_name: &str,
        _model: &str,
    ) -> Option<llm_access_core::store::ManagedAccountModelQuota> {
        None
    }
    /// Return request-eligible candidates for one provider-specific adapter.
    /// The adapter owns ordering and failover selection after this filter.
    fn candidates(&self, upstream: ManagedAccountProvider) -> Vec<ManagedCredential>;

    /// Last provider-advertised account catalog. Missing is unknown, not
    /// evidence that another transport can serve the requested model.
    fn model_catalog(&self, account_name: &str) -> Option<Arc<[String]>>;

    /// Acquire the shared account-policy permit for one candidate.
    fn try_acquire(
        &self,
        account_name: &str,
    ) -> Result<Arc<dyn ManagedRequestLease>, ManagedAccountPoolError>;

    /// Refresh one rejected credential and persist it through the shared
    /// account store. `None` means no refresh credential was available.
    async fn refresh(
        &self,
        account_name: &str,
        rejected_access_token: &str,
    ) -> Result<Option<ManagedCredential>, ManagedAccountPoolError>;
}

#[derive(Debug, Default)]
struct ManagedSelectionState {
    current: Option<ManagedAccountSelection>,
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

/// Shared key/route metadata and request-local account selection state.
#[derive(Clone)]
pub struct ManagedRequestContext {
    /// Key/group policy evaluated by the shared llm-access control plane.
    pub route: ManagedRouteMetadata,
    /// Inbound metadata copied into the shared usage record.
    pub request_metadata: ManagedRequestMetadata,
    pool: Arc<dyn ManagedAccountPool>,
    /// Keeps the shared key-level request permit alive through streaming.
    _key_lease: Arc<dyn ManagedRequestLease>,
    selection: Arc<Mutex<ManagedSelectionState>>,
    model_filter: Option<(String, Option<String>)>,
    requested_model: Option<String>,
    require_advertised_model: bool,
    excluded_accounts: BTreeSet<String>,
    pinned_account: Option<String>,
    registry: Option<Arc<dyn crate::registry::ProviderRegistry>>,
}

impl fmt::Debug for ManagedRequestContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ManagedRequestContext")
            .field("route", &self.route)
            .finish_non_exhaustive()
    }
}

impl ManagedRequestContext {
    /// Build one request-local managed context after key admission.
    pub fn new(
        route: ManagedRouteMetadata,
        request_metadata: ManagedRequestMetadata,
        pool: Arc<dyn ManagedAccountPool>,
        key_lease: Arc<dyn ManagedRequestLease>,
    ) -> Self {
        Self {
            route,
            request_metadata,
            pool,
            _key_lease: key_lease,
            selection: Arc::new(Mutex::new(ManagedSelectionState::default())),
            model_filter: None,
            requested_model: None,
            require_advertised_model: false,
            excluded_accounts: BTreeSet::new(),
            pinned_account: None,
            registry: None,
        }
    }

    /// Snapshot model-eligible accounts before applying their allowance.
    /// The account/model planner also uses this view to report skipped quotas.
    pub(crate) fn model_candidates(
        &self,
        upstream: ManagedAccountProvider,
    ) -> Vec<ManagedCredential> {
        let model = self.request_model_id(upstream);
        self.pool
            .candidates(upstream)
            .into_iter()
            .filter(|candidate| {
                self.pinned_account
                    .as_ref()
                    .is_none_or(|name| name == &candidate.account_name)
            })
            .filter(|candidate| !self.excluded_accounts.contains(&candidate.account_name))
            .filter(|candidate| match self.model_available(candidate, model.as_deref()) {
                Some(available) => available,
                None => !self.require_advertised_model,
            })
            .collect()
    }

    /// Known empty accounts are ineligible even when the entire pool is empty.
    /// The dispatcher can then advance without calling an exhausted upstream.
    pub fn candidates(&self, upstream: ManagedAccountProvider) -> Vec<ManagedCredential> {
        let model = self.request_model_id(upstream);
        let mut candidates = self.model_candidates(upstream);
        candidates.retain(|candidate| {
            !model_quota_exhausted(
                self.model_quota(&candidate.account_name, model.as_deref().unwrap_or_default())
                    .as_ref(),
            )
        });
        candidates
    }

    /// Prefer funded accounts while keeping key/session affinity among accounts
    /// in the same ten-percentage-point allowance band. Rendezvous hashing does
    /// not retain conversation payloads or move every session when a peer
    /// leaves. Unknown or expired allowances remain eligible, after known
    /// positive ones.
    pub fn quota_ordered_candidates(
        &self,
        upstreams: &[ManagedAccountProvider],
        session_id: Option<&str>,
        sequence: u64,
    ) -> Vec<ManagedCredential> {
        use sha2::{Digest, Sha256};
        let mut candidates: Vec<_> = upstreams
            .iter()
            .flat_map(|upstream| self.candidates(*upstream))
            .collect();
        candidates.sort_by_cached_key(|candidate| {
            let model = self
                .request_model_id(candidate.upstream)
                .unwrap_or_default();
            let quota = self.model_quota(&candidate.account_name, &model);
            let band = quota
                .as_ref()
                .filter(|quota| !quota_reset_elapsed(quota))
                .and_then(|quota| quota.remaining_fraction)
                .filter(|remaining| remaining.is_finite() && *remaining > 0.0 && *remaining <= 1.0)
                .map_or(0, |remaining| 1 + ((remaining * 10.0) as u8).min(9));
            let mut hash = Sha256::new();
            hash.update(b"managed-allowance-affinity:v1\0");
            hash.update(self.route.key_id.as_bytes());
            hash.update([0]);
            if let Some(session) = session_id.filter(|session| !session.is_empty()) {
                hash.update(session.as_bytes());
            } else {
                hash.update(sequence.to_be_bytes());
            }
            hash.update([0]);
            hash.update(candidate.account_name.as_bytes());
            let score: [u8; 32] = hash.finalize().into();
            (std::cmp::Reverse(band), std::cmp::Reverse(score))
        });
        candidates
    }

    /// Exhaust the authorized account pool before changing transport or model.
    pub fn account_failover_limit(&self, upstream: ManagedAccountProvider) -> u32 {
        self.candidates(upstream)
            .len()
            .saturating_sub(1)
            .min(u32::MAX as usize) as u32
    }

    /// Read the normalized model's last reported allowance for one account.
    pub fn model_quota(
        &self,
        account: &str,
        model: &str,
    ) -> Option<llm_access_core::store::ManagedAccountModelQuota> {
        let model = model.strip_prefix("antigravity:").unwrap_or(model);
        let model = model.strip_prefix("models/").unwrap_or(model);
        self.pool.model_quota(account, model)
    }

    pub(crate) fn antigravity_model_id(&self, model: &str) -> String {
        self.registry
            .as_ref()
            .and_then(|registry| {
                registry.catalog_model_id(ManagedAccountProvider::Antigravity, model, None)
            })
            .unwrap_or_else(|| {
                let model = model.strip_prefix("antigravity:").unwrap_or(model);
                model.strip_prefix("models/").unwrap_or(model).to_owned()
            })
    }

    /// Release the previous lease before acquiring another account/model pair.
    pub(crate) fn for_account_model(&self, account: &str, model: &str) -> Self {
        self.selection
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .current = None;
        let mut next = self.clone().with_model(model, None);
        next.pinned_account = Some(account.to_owned());
        next.selection = Arc::new(Mutex::new(ManagedSelectionState::default()));
        next
    }

    /// Retry the same provider on an unused account after its own retry loop
    /// has returned an explicit failure, including an SSE prelude rejection.
    pub(crate) fn next_account(&self) -> Option<Self> {
        if self.pinned_account.is_some() {
            return None;
        }
        let current = self.current_selection()?;
        let attempted = self.attempted_accounts();
        if !self
            .candidates(current.credential.upstream)
            .iter()
            .any(|candidate| !attempted.contains(&candidate.account_name))
        {
            return None;
        }
        let mut next = self.clone();
        next.excluded_accounts = attempted.clone();
        self.selection
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .current = None;
        next.selection = Arc::new(Mutex::new(ManagedSelectionState {
            attempted_accounts: attempted,
            ..ManagedSelectionState::default()
        }));
        Some(next)
    }

    fn acquire_candidate(
        &self,
        candidate: &ManagedCredential,
    ) -> Result<Arc<dyn ManagedRequestLease>, ManagedAccountPoolError> {
        let result = self.pool.try_acquire(&candidate.account_name);
        // An admission rejection is also a completed pool attempt. Never loop
        // back indefinitely over accounts blocked by RPM or concurrency policy.
        if result.is_err() {
            self.selection
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .attempted_accounts
                .insert(candidate.account_name.clone());
        }
        result
    }

    /// Attach the data plane's model policy to this request.
    pub fn with_registry(mut self, registry: Arc<dyn crate::registry::ProviderRegistry>) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Apply request-model eligibility without querying storage.
    pub fn with_model(mut self, model: &str, effort: Option<String>) -> Self {
        self.requested_model = Some(model.to_string());
        self.model_filter = Some((model.to_string(), effort));
        self
    }

    /// Original routing model, retained when a transport uses a concrete model.
    pub fn requested_model(&self) -> Option<&str> {
        self.requested_model.as_deref()
    }

    pub fn has_advertised_model(&self, upstream: ManagedAccountProvider) -> bool {
        let model = self.request_model_id(upstream);
        self.candidates(upstream)
            .iter()
            .any(|candidate| self.model_available(candidate, model.as_deref()) == Some(true))
    }

    fn request_model_id(&self, upstream: ManagedAccountProvider) -> Option<String> {
        let (model, effort) = self.model_filter.as_ref()?;
        match self.registry.as_ref() {
            Some(registry) => registry.catalog_model_id(upstream, model, effort.as_deref()),
            None => Some(crate::registry::normalize_incoming_model(model)),
        }
    }

    fn model_available(&self, candidate: &ManagedCredential, model: Option<&str>) -> Option<bool> {
        let model = model?;
        let catalog = self.pool.model_catalog(&candidate.account_name)?;
        Some(catalog.iter().any(|id| id == model))
    }

    /// A transport is visited at most once by the outer dispatcher. Retain
    /// attempted account identities, but release the old permit and give the
    /// new transport its own bounded account-failover budget.
    pub(crate) fn next_transport(&self, model: &str) -> Self {
        let mut next = self.clone();
        next.model_filter = Some((
            model.to_string(),
            self.model_filter
                .as_ref()
                .and_then(|(_, effort)| effort.clone()),
        ));
        next.require_advertised_model = true;
        let attempted_accounts = self.attempted_accounts();
        self.selection
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .current = None;
        next.selection = Arc::new(Mutex::new(ManagedSelectionState {
            attempted_accounts,
            ..ManagedSelectionState::default()
        }));
        next
    }

    /// Acquire and remember one candidate unless another selection won the
    /// request-local race first.
    pub fn select_initial(
        &self,
        candidate: ManagedCredential,
    ) -> Result<ManagedAccountSelection, ManagedAccountPoolError> {
        if let Some(current) = self.current_selection() {
            return Ok(current);
        }
        let lease = self.acquire_candidate(&candidate)?;
        let selection = ManagedAccountSelection {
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
        candidate: ManagedCredential,
        max_swaps: u32,
    ) -> Result<Option<ManagedAccountSelection>, ManagedAccountPoolError> {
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
        let lease = self.acquire_candidate(&candidate)?;
        let selection = ManagedAccountSelection {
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
    pub fn current_selection(&self) -> Option<ManagedAccountSelection> {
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
    ) -> Result<Option<ManagedCredential>, ManagedAccountPoolError> {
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
    /// Shared key/account context for managed requests.
    pub managed_context: Option<ManagedRequestContext>,
    /// Nested-agent headers from Claude Code. Same session id as the parent.
    pub claude_code: ClaudeCodeAgentHeaders,
    /// `/v1/responses` must not commit Anthropic SSE before live open, or
    /// grok-build maps a later `response.failed` to HTTP 500 and retries.
    pub hold_http_until_live_open: bool,
}

/// Keep equal-balance accounts stable within a key-scoped conversation.
/// Callers still sort by available allowance after applying this tie-break.
pub fn session_route_rotation(session_id: Option<&str>, fallback: usize) -> usize {
    use sha2::{Digest, Sha256};
    session_id.map_or(fallback, |session| {
        let digest = Sha256::digest(session.as_bytes());
        u64::from_be_bytes(digest[..8].try_into().expect("SHA256 prefix")) as usize
    })
}

/// Unknown allowances remain eligible. A zero snapshot expires at its reset
/// time. Positive balances remain eligible for quota-aware ordering.
pub(crate) fn model_quota_exhausted(
    quota: Option<&llm_access_core::store::ManagedAccountModelQuota>,
) -> bool {
    quota.is_some_and(|quota| quota.remaining_fraction == Some(0.0) && !quota_reset_elapsed(quota))
}

fn quota_reset_elapsed(quota: &llm_access_core::store::ManagedAccountModelQuota) -> bool {
    quota
        .reset_at
        .as_deref()
        .and_then(|reset| {
            time::OffsetDateTime::parse(reset, &time::format_description::well_known::Rfc3339).ok()
        })
        .is_some_and(|reset| reset <= time::OffsetDateTime::now_utc())
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use async_trait::async_trait;
    use llm_access_core::store::{ManagedAccountModelQuota, ManagedAccountProvider};

    use super::{
        ManagedAccountPool, ManagedAccountPoolError, ManagedCredential, ManagedRequestContext,
        ManagedRequestLease, ManagedRequestMetadata, ManagedRouteMetadata,
    };

    struct QuotaPool {
        candidates: Vec<ManagedCredential>,
        quotas: HashMap<String, ManagedAccountModelQuota>,
    }

    #[async_trait]
    impl ManagedAccountPool for QuotaPool {
        fn candidates(&self, _: ManagedAccountProvider) -> Vec<ManagedCredential> {
            self.candidates.clone()
        }

        fn model_catalog(&self, _: &str) -> Option<Arc<[String]>> {
            Some(Arc::from(["grok-4.6".to_string()]))
        }

        fn model_quota(&self, account: &str, _: &str) -> Option<ManagedAccountModelQuota> {
            self.quotas.get(account).cloned()
        }

        fn try_acquire(
            &self,
            _: &str,
        ) -> Result<Arc<dyn ManagedRequestLease>, ManagedAccountPoolError> {
            Ok(Arc::new(()))
        }

        async fn refresh(
            &self,
            _: &str,
            _: &str,
        ) -> Result<Option<ManagedCredential>, ManagedAccountPoolError> {
            Ok(None)
        }
    }

    fn quota_context(candidates: &[&str], quotas: &[(&str, Option<f64>)]) -> ManagedRequestContext {
        let candidates = candidates
            .iter()
            .map(|name| ManagedCredential {
                upstream: ManagedAccountProvider::Grok,
                account_name: (*name).to_owned(),
                access_token: "fixture".to_owned(),
                selected_team_id: None,
                refresh_token: None,
                api_key: None,
                grok_bot_inference_renewal_credential: None,
                expires_at_ms: None,
                issuer: None,
                client_id: None,
                proxy: None,
            })
            .collect();
        let quotas = quotas
            .iter()
            .map(|(name, remaining_fraction)| {
                ((*name).to_owned(), ManagedAccountModelQuota {
                    remaining_fraction: *remaining_fraction,
                    reset_at: None,
                })
            })
            .collect();
        ManagedRequestContext::new(
            ManagedRouteMetadata {
                key_id: "key".to_owned(),
                key_name: "key".to_owned(),
                account_group_id_at_event: None,
                route_strategy_at_event: "auto".to_owned(),
                moderation_enabled: false,
            },
            ManagedRequestMetadata::default(),
            Arc::new(QuotaPool {
                candidates,
                quotas,
            }),
            Arc::new(()),
        )
        .with_model("grok-4.6", None)
    }

    #[test]
    fn quota_ordering_prefers_funded_accounts_with_stable_near_equal_affinity() {
        let names = ["low", "high-a", "high-b", "unknown", "empty"];
        let quotas = [
            ("low", Some(0.11)),
            ("high-a", Some(0.93)),
            ("high-b", Some(0.99)),
            ("empty", Some(0.0)),
        ];
        let context = quota_context(&names, &quotas);
        let reverse = quota_context(&names.into_iter().rev().collect::<Vec<_>>(), &quotas);
        let mut seen = std::collections::BTreeSet::new();
        for i in 0..64 {
            let session = format!("session-{i}");
            let order = context.quota_ordered_candidates(
                &[ManagedAccountProvider::Grok],
                Some(&session),
                0,
            );
            let repeated = reverse.quota_ordered_candidates(
                &[ManagedAccountProvider::Grok],
                Some(&session),
                999,
            );
            let ids: Vec<_> = order.iter().map(|c| c.account_name.as_str()).collect();
            assert_eq!(
                ids,
                repeated
                    .iter()
                    .map(|c| c.account_name.as_str())
                    .collect::<Vec<_>>()
            );
            assert_eq!(&ids[2..], &["low", "unknown"]);
            seen.insert(ids[0].to_string());
        }
        assert_eq!(seen, ["high-a".to_string(), "high-b".to_string()].into());
        let changed = quota_context(&names, &[
            ("low", Some(0.95)),
            ("high-a", Some(0.13)),
            ("high-b", Some(0.01)),
            ("empty", Some(0.0)),
        ]);
        assert_eq!(
            changed.quota_ordered_candidates(&[ManagedAccountProvider::Grok], Some("session-0"), 0)
                [0]
            .account_name,
            "low"
        );
    }

    #[test]
    fn expired_or_invalid_allowance_never_outranks_current_positive_allowance() {
        let mut context = quota_context(&["old", "current", "unknown", "invalid"], &[]);
        context.pool = Arc::new(QuotaPool {
            candidates: context.model_candidates(ManagedAccountProvider::Grok),
            quotas: HashMap::from([
                ("old".into(), ManagedAccountModelQuota {
                    remaining_fraction: Some(1.0),
                    reset_at: Some("2000-01-01T00:00:00Z".into()),
                }),
                ("current".into(), ManagedAccountModelQuota {
                    remaining_fraction: Some(0.01),
                    reset_at: None,
                }),
                ("unknown".into(), ManagedAccountModelQuota {
                    remaining_fraction: Some(f64::NAN),
                    reset_at: None,
                }),
                ("invalid".into(), ManagedAccountModelQuota {
                    remaining_fraction: Some(1.5),
                    reset_at: None,
                }),
            ]),
        });
        for sequence in 0..32 {
            assert_eq!(
                context.quota_ordered_candidates(&[ManagedAccountProvider::Grok], None, sequence)
                    [0]
                .account_name,
                "current"
            );
        }
    }

    #[test]
    fn credential_debug_output_redacts_secret_material() {
        let credential = ManagedCredential {
            selected_team_id: None,
            upstream: ManagedAccountProvider::Cursor,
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

    #[test]
    fn empty_allowance_is_skipped_when_a_funded_candidate_exists() {
        let context =
            quota_context(&["empty", "funded"], &[("empty", Some(0.0)), ("funded", Some(0.25))]);
        let candidates = context.candidates(ManagedAccountProvider::Grok);
        assert_eq!(
            candidates
                .iter()
                .map(|candidate| candidate.account_name.as_str())
                .collect::<Vec<_>>(),
            vec!["funded"]
        );
    }

    #[test]
    fn positive_or_unknown_allowances_do_not_reorder_session_candidates() {
        for remaining in [None, Some(0.01), Some(0.9)] {
            let context =
                quota_context(&["sticky", "other"], &[("sticky", remaining), ("other", Some(0.8))]);
            let candidates = context.candidates(ManagedAccountProvider::Grok);
            assert_eq!(candidates.len(), 2);
            assert_eq!(candidates[0].account_name, "sticky");
            assert_eq!(candidates[1].account_name, "other");
        }
    }

    #[test]
    fn unknown_invalid_and_reset_allowances_remain_eligible() {
        for remaining in [None, Some(f64::NAN), Some(-1.0), Some(1.5)] {
            let context = quota_context(&["unknown", "empty"], &[
                ("unknown", remaining),
                ("empty", Some(0.0)),
            ]);
            let candidates = context.candidates(ManagedAccountProvider::Grok);
            assert_eq!(candidates.len(), 1);
            assert_eq!(candidates[0].account_name, "unknown");
        }
        let mut context = quota_context(&["reset"], &[("reset", Some(0.0))]);
        let pool = QuotaPool {
            candidates: context.model_candidates(ManagedAccountProvider::Grok),
            quotas: HashMap::from([("reset".to_string(), ManagedAccountModelQuota {
                remaining_fraction: Some(0.0),
                reset_at: Some("2000-01-01T00:00:00Z".to_string()),
            })]),
        };
        context.pool = Arc::new(pool);
        assert_eq!(context.candidates(ManagedAccountProvider::Grok).len(), 1);
    }

    #[test]
    fn an_all_empty_pool_has_no_dispatchable_candidates() {
        let context = quota_context(&["empty-a", "empty-b"], &[
            ("empty-a", Some(0.0)),
            ("empty-b", Some(0.0)),
        ]);
        let candidates = context.candidates(ManagedAccountProvider::Grok);
        assert!(candidates.is_empty());
    }
}
