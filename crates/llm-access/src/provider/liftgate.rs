//! Optional, credential-bound Kiro handoff. The protected client never accepts
//! a URL, auth header or admission result from the request or catalog.
mod affinity;
mod catalog;
mod samples;
pub(super) use affinity::Continuation;
pub(crate) use samples::project_usage;
mod window;
use std::{
    io::Read,
    path::Path,
    sync::{Arc, OnceLock},
    time::Duration,
};

use anyhow::{ensure, Context};
use axum::http::{header, HeaderValue};
use llm_access_core::store::{AuthenticatedKey, FamilyMapping};
use parking_lot::Mutex;
use serde_json::{json, Value};

use super::{
    content_review::{
        apply_content_reviews, history, review_protected_handoff, ContentGate, ContentReviewInput,
        ExplicitApproval,
    },
    ProviderDispatchDeps,
};
use crate::global_request_limiter::{GlobalRequestLimiter, LiftgateDenial, LIFTGATE_RPM};

pub(super) const MODEL: &str = "claude-sonnet-5-6";
pub(super) const PROVIDER: &str = llm_access_core::store::LIFTGATE_DESTINATION;
pub(super) const RETRIES: u8 = 1;
const BASE: &str = "http://127.0.0.1:8787/p/claude-code/v1";
const CREDENTIAL: &str = "llm-access-liftgate.key";
static SERVICE: OnceLock<Arc<Service>> = OnceLock::new();

#[cfg(test)]
tokio::task_local! {
    static FIXTURE: Arc<Service>;
}

fn service() -> Option<Arc<Service>> {
    #[cfg(test)]
    if let Ok(service) = FIXTURE.try_with(Arc::clone) {
        return Some(service);
    }
    SERVICE.get().cloned()
}

#[cfg(test)]
pub(super) async fn with_fixture<F: std::future::Future>(origin: &str, future: F) -> F::Output {
    with_catalog_fixture(origin, true, future).await
}

#[cfg(test)]
pub(super) async fn with_catalog_fixture<F: std::future::Future>(
    origin: &str,
    fresh: bool,
    future: F,
) -> F::Output {
    assert!(origin.starts_with("http://127.0.0.1:"));
    let mut service = Service::new("fixture-service-token").expect("fake service");
    if fresh {
        service.catalog.mark_fresh();
    }
    service.test_base = Some(format!("{origin}/p/claude-code/v1"));
    FIXTURE.scope(Arc::new(service), future).await
}

struct Service {
    affinity: affinity::Bindings,
    samples: samples::Cache,
    window: window::Window,
    history: history::History,
    ledger: llm_access_handoff::Ledger,
    catalog: catalog::Catalog,
    client: reqwest::Client,
    authorization: HeaderValue,
    #[cfg(test)]
    test_base: Option<String>,
}

impl Service {
    fn load(directory: &Path) -> anyhow::Result<Self> {
        let path = directory.join(CREDENTIAL);
        let directory_meta = directory
            .symlink_metadata()
            .context("missing service credential directory")?;
        ensure!(directory_meta.is_dir(), "invalid service credential directory");
        let metadata = path
            .symlink_metadata()
            .context("missing Liftgate service credential")?;
        ensure!(metadata.is_file() && metadata.len() <= 4096, "invalid Liftgate credential file");
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let private = metadata.mode() & 0o077 == 0;
            // With an ACL for User=, systemd can expose root:root 0440 in
            // a root:root 0550 directory on the protected credentials mount.
            let credential_mount = cfg!(target_os = "linux")
                && directory.parent() == Some(Path::new("/run/credentials"))
                && directory_meta.uid() == 0
                && directory_meta.gid() == 0
                && directory_meta.mode() & 0o777 == 0o550
                && metadata.uid() == 0
                && metadata.gid() == 0
                && metadata.mode() & 0o777 == 0o440;
            ensure!(private || credential_mount, "Liftgate credential must be private");
        }
        let mut raw = String::new();
        std::fs::File::open(path)?
            .take(4097)
            .read_to_string(&mut raw)?;
        Self::new(raw.trim())
    }

    fn new(secret: &str) -> anyhow::Result<Self> {
        ensure!(
            (1..=4096).contains(&secret.len()) && secret.bytes().all(|b| b.is_ascii_graphic()),
            "invalid Liftgate credential"
        );
        let mut authorization = HeaderValue::from_str(&format!("Bearer {secret}"))?;
        authorization.set_sensitive(true);
        let client = reqwest::Client::builder()
            .no_proxy()
            .http1_only()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .pool_max_idle_per_host(0)
            .connect_timeout(Duration::from_secs(3))
            .build()?;
        Ok(Self {
            affinity: affinity::Bindings::default(),
            samples: samples::Cache::default(),
            window: window::Window::default(),
            history:history::History::default(),
            ledger: llm_access_handoff::Ledger::default(),
            catalog: catalog::Catalog::default(),
            client,
            authorization,
            #[cfg(test)]
            test_base: None,
        })
    }

    fn base(&self) -> &str {
        #[cfg(test)]
        if let Some(base) = &self.test_base {
            return base;
        }
        BASE
    }
}

pub(crate) fn initialize(
    cache: Option<llm_access_handoff::RequestCacheConfig>,
) -> anyhow::Result<()> {
    match std::env::var("LLM_ACCESS_LIFTGATE_CLAUDE_CODE_ENABLED").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("0") => return Ok(()),
        Ok("1") => {},
        _ => anyhow::bail!("LLM_ACCESS_LIFTGATE_CLAUDE_CODE_ENABLED must be 0 or 1"),
    }
    let directory = std::env::var_os("CREDENTIALS_DIRECTORY")
        .context("missing service credential directory for Liftgate")?;
    let mut service = Service::load(Path::new(&directory))?;
    service.ledger = llm_access_handoff::Ledger::new(cache)?;
    SERVICE
        .set(Arc::new(service))
        .map_err(|_| anyhow::anyhow!("Liftgate already initialized"))?;
    tracing::info!(rpm = LIFTGATE_RPM, "protected Liftgate handoff ready");
    Ok(())
}

pub(super) fn ledger() -> Option<llm_access_handoff::Ledger> {
    service().map(|s| s.ledger.clone())
}

pub(super) fn priority_available() -> bool {
    service().is_some_and(|s| s.window.remaining().is_none())
}

/// Read one sanitized service receipt on explicit demand. The endpoint is
/// derived exclusively from the fixed local peer and the credential never
/// leaves this process. This request shares admission with model calls.
pub(crate) async fn detail(
    id: &str,
    usage_id: &str,
    limiter: &GlobalRequestLimiter,
) -> Result<Value, axum::http::StatusCode> {
    use axum::http::StatusCode;
    if !llm_access_handoff::valid_pair(id, usage_id) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let service = service().ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let origin = service
        .base()
        .strip_suffix("/p/claude-code/v1")
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    limiter.admit_liftgate().await.map_err(|e| match e {
        LiftgateDenial::Full {
            ..
        } => StatusCode::TOO_MANY_REQUESTS,
        LiftgateDenial::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
    })?;
    let mut response = service
        .client
        .get(format!("{origin}/api/recovery/{id}"))
        .timeout(Duration::from_secs(4))
        .header(header::AUTHORIZATION, service.authorization.clone())
        .header("x-lg-usage-id", usage_id)
        .send()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    if response.status() == StatusCode::NOT_FOUND {
        return Err(StatusCode::NOT_FOUND);
    }
    if response.status() != StatusCode::OK {
        return Err(StatusCode::BAD_GATEWAY);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?
    {
        if bytes.len().saturating_add(chunk.len()) > 4096 {
            return Err(StatusCode::BAD_GATEWAY);
        }
        bytes.extend_from_slice(&chunk);
    }
    llm_access_handoff::detail(&bytes, id, usage_id).ok_or(StatusCode::BAD_GATEWAY)
}

/// Inventory reads and editing never initiate upstream traffic.
pub(crate) fn target_supported(selector: &str) -> bool {
    service().map_or_else(
        || catalog::Catalog::default().supports(selector),
        |s| s.catalog.supports(selector),
    )
}

pub(crate) fn policy() -> Value {
    let service = service();
    let catalog = service
        .as_ref()
        .map_or_else(|| catalog::Catalog::default().view(), |s| s.catalog.view());
    json!({"enabled":service.is_some(),"model":catalog["latest"]["sonnet"],"rpm":LIFTGATE_RPM,
        "catalog":catalog, "quota":service.as_ref().and_then(|s| s.window.report()),
        "content_only":true,"review_trigger":"keyword_hit",
        "window_seconds":60,"before":"grok","requires_content_approval":true})
}

pub(super) fn extra_attempts() -> usize {
    if service().is_some() {
        1 + usize::from(RETRIES)
    } else {
        0
    }
}

pub(crate) fn reserved_url(url: &str) -> bool {
    // Reserve the port for this service, including DNS aliases and alternate
    // loopback spellings. A custom node or discovery probe must never use it.
    let Ok(url) = url::Url::parse(url) else { return false };
    let Some(service) = service() else { return false };
    url.port() == Some(8787)
        || url::Url::parse(service.base()).is_ok_and(|base| base.origin() == url.origin())
}

#[derive(Default, Clone)]
pub(super) struct Turn(Arc<Mutex<TurnState>>);

#[derive(Default)]
struct TurnState {
    binding: Option<affinity::Pending>,
    pending: Option<history::Pending>,
    gate: Option<Screening>,
    entry: Option<ReviewedEntry>,
    visited: bool,
}

// A fresh Turn is created for each authenticated client request. Only a
// successful semantic decision can be shared between native attempts.
struct ReviewedEntry {
    digest: [u8; 32],
    approval: ExplicitApproval,
    diagnostics: Value,
}

fn fingerprint(body: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(body).into()
}

enum Screening {
    Disabled,
    PolicyChanged,
    Unchecked,
    Approved(ExplicitApproval, Value),
}

impl Turn {
    pub(super) fn seal_review(
        &self,
        usage: &str,
        session: &str,
        reply: llm_access_handoff::ToolReply,
    ) {
        let (pending, binding) = {
            let mut state = self.0.lock();
            (state.pending.take(), state.binding.take())
        };
        if let Some(binding) = binding {
            binding.seal(usage, session, reply.clone());
        }
        if let Some(pending) = pending {
            pending.seal(usage, reply);
        }
    }

    pub(super) async fn review_entry(
        &self,
        screening: crate::moderation::ModerationScreening,
        key: &AuthenticatedKey,
        body: &[u8],
        deps: &ProviderDispatchDeps,
    ) -> ContentGate {
        use crate::moderation::ModerationScreening;
        let gate = &deps.moderation_gate;
        if let ModerationScreening::Review(hit) = &screening {
            if let Some(entry) = &self.0.lock().entry {
                if entry.diagnostics["content_review"]["review_id"] == hit.review_id
                    && hit.scan.current(gate, &key.key_id).is_ok()
                    && entry.approval.current(gate, &key.key_id).is_ok()
                    && entry.digest == fingerprint(body)
                {
                    let mut diagnostics = entry.diagnostics.clone();
                    diagnostics["content_review"]["reused_for_attempt"] = json!(true);
                    return ContentGate::Allow {
                        diagnostics: Some(diagnostics),
                        approval: Some(entry.approval.clone()),
                    };
                }
            }
        }
        let verdict = apply_content_reviews(
            [screening],
            gate,
            key,
            ContentReviewInput {
                client_body: body,
                normalized_body: body,
            },
            deps,
        )
        .await;
        if let ContentGate::Allow {
            approval: Some(proof),
            diagnostics: Some(report),
        } = &verdict
        {
            self.0.lock().entry = Some(ReviewedEntry {
                digest: fingerprint(body),
                approval: proof.clone(),
                diagnostics: report.clone(),
            });
        }
        verdict
    }

    /// Explicit graphs add the two gateway-owned conversation IDs. Rebind
    /// solely at that site, before the admitted request enters the graph.
    pub(super) fn graph_envelope(&self, original: &[u8], admitted: &[u8]) {
        if let Some(entry) = &mut self.0.lock().entry {
            if entry.digest == fingerprint(original) {
                entry.digest = fingerprint(admitted);
            }
        }
    }

    /// Share one handoff across all native retries and all graph segments.
    pub(super) fn screened(
        &self,
        enabled: bool,
        approval: Option<ExplicitApproval>,
        diagnostics: Option<&Value>,
    ) {
        let mut state = self.0.lock();
        if state.visited {
            return;
        }
        state.gate = Some(match (enabled, approval, diagnostics) {
            (false, _, _) => Screening::Disabled,
            (true, Some(token), report) => {
                Screening::Approved(token, report.map_or(Value::Null,|d|d["content_review"].clone()))
            },
            (true, None, None) => Screening::Unchecked,
            _ => Screening::PolicyChanged,
        });
    }

    pub(super) fn route(
        &self,
        deps: &ProviderDispatchDeps,
        mappings: &[FamilyMapping],
    ) -> Option<Route> {
        Some(Route {
            turn: self.clone(),
            service: service()?,
            mappings: mappings.iter().filter(|r| r.destination == PROVIDER).cloned().collect(),
            limiter: deps.global_request_limiter.clone(),
            reviewer: Arc::new(deps.clone()),
        })
    }
}

#[derive(Clone)]
pub(super) struct Route {
    mappings: Vec<FamilyMapping>,
    turn: Turn,
    service: Arc<Service>,
    limiter: Arc<GlobalRequestLimiter>,
    reviewer: Arc<ProviderDispatchDeps>,
}

pub(super) struct Approved {
    pub(super) model: String,
    proof: ExplicitApproval,
    review_deadline: Option<std::time::Instant>,
    gate: Arc<crate::moderation::ModerationGate>,
    service: Arc<Service>,
    limiter: Arc<GlobalRequestLimiter>,
}

impl Route {
    pub(super) async fn evaluate(
        &self,
        key: &AuthenticatedKey,
        body: &[u8],
        original_model: &str,
        headers: &axum::http::HeaderMap,
        endpoint: &str,
    ) -> Option<(Option<Approved>, Value)> {
        let screening = {
            let mut state = self.turn.0.lock();
            if state.visited {
                return None;
            }
            state.visited = true;
            state.gate.take()
        };
        // Admission at the key boundary has already run. Avoid even the
        // node-specific review and catalog refresh for a known closed window.
        if let Some(backoff) = self.service.window.report() {
            return Some((
                None,
                json!({
                    "provider":PROVIDER, "rpm":LIFTGATE_RPM, "requested_model":original_model,
                    "approved":false, "reason":backoff["reason"], "quota":backoff, "sent":false
                }),
            ));
        }
        let mut check = history::Check {
            history: &self.service.history,
            headers,
            ledger: &self.service.ledger,
            endpoint,
            pending: None,
        };
        let (approval, reason, review) = match screening {
            Some(Screening::Approved(token, report)) => {
                review_protected_handoff(key, body, &self.reviewer, token, report, &mut check).await
            },
            Some(Screening::Unchecked) => (None, "keyword_scan_incomplete", Value::Null),
            Some(Screening::Disabled) => (None, "moderation_disabled", Value::Null),
            Some(Screening::PolicyChanged) => (None, "policy_changed", Value::Null),
            None => (None, "unreviewed", Value::Null),
        };
        let catalog = &self.service.catalog;
        let choice = catalog::Choice::new(&self.mappings, original_model);
        let refresh = if approval.is_some() {
            catalog.refresh_if_due(&self.service, &self.limiter).await
        } else {
            None
        };
        let (model, mapping) = catalog.select(choice);
        let mut report = json!({"provider":PROVIDER,"model":model,"rpm":LIFTGATE_RPM,
            "requested_model":original_model,"mapping":mapping,
            "approved":approval.is_some(),"reason":reason,"review":review});
        if let Some(refresh) = refresh {
            report["catalog_refresh"] = refresh;
        }
        if model.is_empty() {
            if approval.is_some() {
                report["reason"] = json!("model_unavailable");
            }
            report["approved"] = json!(false);
            return Some((None, report));
        }
        let review_deadline = check.pending.as_ref().map(history::Pending::valid_until);
        if approval.is_some() {
            let binding = self.service.affinity.prepare(body, endpoint, &model);
            let mut state = self.turn.0.lock();
            state.pending = check.pending;
            state.binding = binding;
        }
        let allowed = approval.map(|proof| Approved {
            model,
            proof,
            review_deadline,
            gate: Arc::clone(&self.reviewer.moderation_gate),
            service: self.service.clone(),
            limiter: self.limiter.clone(),
        });
        Some((allowed, report))
    }
}

impl Approved {
    pub(super) fn window(&self) -> Option<Value> {
        self.service.window.report()
    }

    pub(super) fn observe_headers(&self, response: &reqwest::Response) -> Option<Value> {
        self.service
            .window
            .observe(response.status(), response.headers())
    }

    pub(super) fn base(&self) -> &str {
        self.service.base()
    }
    pub(super) fn client(&self) -> &reqwest::Client {
        &self.service.client
    }

    pub(super) fn ledger(&self) -> &llm_access_handoff::Ledger {
        &self.service.ledger
    }

    pub(super) async fn request(
        &self,
        key: &str,
        messages: bool,
        link: HeaderValue,
    ) -> Result<reqwest::RequestBuilder, (&'static str, Option<u64>)> {
        // A retry can outlive a policy reload or a session ban. Verify the
        // in-memory proof immediately before every physical send.
        let check = || {
            if let Some((reason, remaining, _)) = self.service.window.remaining() {
                return Err((reason, Some(remaining)));
            }
            if self
                .review_deadline
                .is_some_and(|until| std::time::Instant::now() >= until)
            {
                return Err(("review_expired", None));
            }
            self.proof
                .current(&self.gate, key)
                .map_err(|code| (code, None))
        };
        check()?;
        self.limiter
            .admit_liftgate()
            .await
            .map_err(|denial| match denial {
                LiftgateDenial::Full {
                    retry_after_ms,
                } => ("liftgate_rpm_exceeded", Some(retry_after_ms)),
                LiftgateDenial::Unavailable => ("liftgate_limiter_unavailable", None),
            })?;
        check()?;
        let path = if messages { "messages" } else { "responses" };
        let mut request = self
            .service
            .client
            .post(format!("{}/{path}", self.base()))
            .header(llm_access_handoff::HANDOFF, link)
            .header(header::AUTHORIZATION, self.service.authorization.clone());
        if messages {
            request = request.header("anthropic-version", "2023-06-01");
        }
        Ok(request)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::{
        fs,
        os::unix::fs::{symlink, PermissionsExt},
    };

    use super::*;

    #[test]
    fn liftgate_credential_is_private_bounded_and_never_printable() {
        let dir = tempfile::tempdir().expect("private test directory");
        let path = dir.path().join(CREDENTIAL);
        assert!(Service::load(dir.path()).is_err());
        fs::write(&path, "fixture-key\n").expect("fake credential");
        for mode in [0o440, 0o644, 0o604] {
            fs::set_permissions(&path, fs::Permissions::from_mode(mode)).expect("fixture mode");
            assert!(Service::load(dir.path()).is_err());
        }
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("fixture mode");
        let service = Service::load(dir.path()).expect("private credential");
        assert!(service.authorization.is_sensitive());
        assert!(!format!("{:?}", service.authorization).contains("fixture-key"));
        for invalid in [String::new(), "invalid\nkey".to_owned(), "x".repeat(4097)] {
            fs::write(&path, invalid).expect("invalid fixture");
            assert!(Service::load(dir.path()).is_err());
        }
        let other = dir.path().join("other");
        fs::rename(&path, &other).expect("rename");
        fs::write(&other, "fixture-key").expect("fixture");
        symlink(&other, &path).expect("test link");
        assert!(Service::load(dir.path()).is_err());
    }
}
