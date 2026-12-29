//! Optional, credential-bound Kiro handoff. The protected client never accepts
//! a URL, auth header or admission result from the request or catalog.
mod catalog;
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
    content_review::{review_protected_handoff, ExplicitApproval},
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

pub(crate) fn initialize() -> anyhow::Result<()> {
    match std::env::var("LLM_ACCESS_LIFTGATE_CLAUDE_CODE_ENABLED").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("0") => return Ok(()),
        Ok("1") => {},
        _ => anyhow::bail!("LLM_ACCESS_LIFTGATE_CLAUDE_CODE_ENABLED must be 0 or 1"),
    }
    let directory = std::env::var_os("CREDENTIALS_DIRECTORY")
        .context("missing service credential directory for Liftgate")?;
    let service = Service::load(Path::new(&directory))?;
    SERVICE
        .set(Arc::new(service))
        .map_err(|_| anyhow::anyhow!("Liftgate already initialized"))?;
    tracing::info!(rpm = LIFTGATE_RPM, "protected Liftgate handoff ready");
    Ok(())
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
        "catalog":catalog, "content_only":true,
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
    gate: Option<Screening>,
    visited: bool,
}

enum Screening {
    Disabled,
    PolicyChanged,
    NeedsReview,
    Approved(ExplicitApproval, Value),
}

impl Turn {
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
            (true, Some(token), Some(report)) => {
                Screening::Approved(token, report["content_review"].clone())
            },
            (true, None, None) => Screening::NeedsReview,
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
    _proof: ExplicitApproval,
    service: Arc<Service>,
    limiter: Arc<GlobalRequestLimiter>,
}

impl Route {
    pub(super) async fn evaluate(
        &self,
        key: &AuthenticatedKey,
        body: &[u8],
        original_model: &str,
    ) -> Option<(Option<Approved>, Value)> {
        let screening = {
            let mut state = self.turn.0.lock();
            if state.visited {
                return None;
            }
            state.visited = true;
            state.gate.take()
        };
        let (approval, reason, review) = match screening {
            Some(Screening::Approved(token, report)) => (Some(token), "entry_approved", report),
            Some(Screening::NeedsReview) => {
                let (token, report) = review_protected_handoff(key, body, &self.reviewer).await;
                let reason = if token.is_some() {
                    "handoff_approved"
                } else if report["review_completed"] == true {
                    "review_blocked"
                } else {
                    "review_failed"
                };
                (token, reason, report)
            },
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
        let allowed = approval.map(|proof| Approved {
            model,
            _proof: proof,
            service: self.service.clone(),
            limiter: self.limiter.clone(),
        });
        Some((allowed, report))
    }
}

impl Approved {
    pub(super) fn base(&self) -> &str {
        self.service.base()
    }
    pub(super) fn client(&self) -> &reqwest::Client {
        &self.service.client
    }

    pub(super) async fn request(
        &self,
        messages: bool,
    ) -> Result<reqwest::RequestBuilder, LiftgateDenial> {
        self.limiter.admit_liftgate().await?;
        let path = if messages { "messages" } else { "responses" };
        let mut request = self
            .service
            .client
            .post(format!("{}/{path}", self.base()))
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
