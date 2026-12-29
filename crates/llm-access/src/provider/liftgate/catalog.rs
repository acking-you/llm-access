//! Approved requests can refresh the same-instance model list. Inventory
//! reads never trigger traffic, and a selection stays fixed across retries.
use std::time::{Duration, Instant};

use llm_access_core::store::{FamilyMapping, ModelFamily};
use parking_lot::RwLock;
use serde::Deserialize;
use serde_json::{json, Value};

use super::{header, GlobalRequestLimiter, Service, MODEL, PROVIDER};

// Conservative Claude Code subscription menu. A verified instance may
// advertise fewer models or a plan that includes Fable.
const BUILTIN: [&str; 3] = ["claude-opus-5-6", MODEL, "claude-haiku-5-5"];
const DAY: Duration = Duration::from_secs(24 * 3600);
const MAX_BODY: usize = 256 * 1024;

#[derive(Default)]
struct Snapshot {
    attempted: Option<Instant>,
    models: Vec<String>,
    last_fetch_failed: bool,
}

impl Snapshot {
    fn due(&self) -> bool {
        self.attempted.is_none_or(|at| at.elapsed() >= DAY)
    }

    fn source(&self) -> &'static str {
        if self.models.is_empty() {
            "bundled"
        } else if self.last_fetch_failed {
            "last_good"
        } else {
            "instance"
        }
    }

    fn available(&self) -> impl Iterator<Item = &str> {
        let bundled = self.models.is_empty();
        let entitled = !self.last_fetch_failed && !self.due();
        BUILTIN
            .into_iter()
            .filter(move |_| bundled)
            .chain(self.models.iter().map(String::as_str))
            .filter(move |id| entitled || !id.starts_with("claude-fable-"))
    }

    fn latest(&self, tier: ModelFamily) -> Option<&str> {
        best(self.available(), tier)
    }

    fn resolve<'a>(&'a self, selector: &str) -> Option<(&'a str, &'static str)> {
        let tier = match selector {
            "latest:opus" => ModelFamily::Opus,
            "latest:haiku" => ModelFamily::Haiku,
            "latest:sonnet" => ModelFamily::Sonnet,
            "latest:fable" => ModelFamily::Fable,
            id => {
                return self
                    .available()
                    .find(|known| *known == id)
                    .map(|m| (m, "fixed"))
            },
        };
        self.latest(tier).map(|m| (m, self.source()))
    }

    fn select(&self, choice: Choice<'_>) -> (String, Value) {
        let Choice {
            family,
            selector,
            overridden,
        } = choice;
        let (model, source) = self.resolve(selector).unwrap_or(("", "unavailable"));
        (
            model.to_owned(),
            json!({
                "family":family, "selector":selector, "override":overridden,
                "source":source, "model":model,
            }),
        )
    }
}

fn default_selector(family: Option<ModelFamily>) -> &'static str {
    match family {
        Some(ModelFamily::Opus | ModelFamily::Fable) => "latest:opus",
        Some(ModelFamily::Haiku) => "latest:haiku",
        _ => "latest:sonnet",
    }
}

pub(super) struct Choice<'a> {
    family: Option<ModelFamily>,
    selector: &'a str,
    overridden: bool,
}

impl<'a> Choice<'a> {
    pub(super) fn new(rules: &'a [FamilyMapping], original: &str) -> Self {
        let family = ModelFamily::of(original);
        let configured = family.and_then(|f| FamilyMapping::find(rules, PROVIDER, f));
        Self {
            family,
            selector: configured.unwrap_or_else(|| default_selector(family)),
            overridden: configured.is_some(),
        }
    }
}

fn best<'a>(ids: impl IntoIterator<Item = &'a str>, tier: ModelFamily) -> Option<&'a str> {
    ids.into_iter()
        .filter_map(|id| {
            let (family, version) = FamilyMapping::claude_version(id)?;
            (family == tier).then_some((version, id))
        })
        .max()
        .map(|(_, id)| id)
}

#[derive(Default)]
pub(super) struct Catalog {
    snapshot: RwLock<Snapshot>,
    refresh: tokio::sync::Mutex<()>,
}

impl Catalog {
    #[cfg(test)]
    pub(super) fn mark_fresh(&self) {
        self.snapshot.write().attempted = Some(Instant::now());
    }

    pub(super) fn supports(&self, selector: &str) -> bool {
        self.snapshot.read().resolve(selector).is_some()
    }

    pub(super) fn view(&self) -> Value {
        let state = self.snapshot.read();
        let mut latest = json!({});
        let mut sources = json!({});
        for (key, tier) in [
            ("opus", ModelFamily::Opus),
            ("sonnet", ModelFamily::Sonnet),
            ("haiku", ModelFamily::Haiku),
            ("fable", ModelFamily::Fable),
        ] {
            if let Some(model) = state.latest(tier) {
                latest[key] = json!(model);
                sources[key] = json!(state.source());
            }
        }
        let models = state.available().collect::<Vec<_>>();
        json!({
            "models":models,
            "latest":latest,
            "sources":sources,
            "defaults":{"opus":default_selector(Some(ModelFamily::Opus)), "fable":default_selector(Some(ModelFamily::Fable)),
              "haiku":default_selector(Some(ModelFamily::Haiku)), "sonnet":default_selector(Some(ModelFamily::Sonnet))},
            "otherwise":default_selector(None),
            "source":state.source()
        })
    }

    pub(super) fn select(&self, choice: Choice<'_>) -> (String, Value) {
        self.snapshot.read().select(choice)
    }

    // Caller has already checked an ExplicitApproval. One catalog start
    // consumes the same shared window as any other physical Liftgate call.
    pub(super) async fn refresh_if_due(
        &self,
        service: &Service,
        limiter: &GlobalRequestLimiter,
    ) -> Option<Value> {
        let _guard = self.refresh.lock().await;
        if !self.snapshot.read().due() {
            return None;
        }
        if limiter.admit_liftgate().await.is_err() {
            return Some(json!({"started":false,"reason":"admission_denied"}));
        }
        let started_at_ms = crate::provider::util::now_millis();
        let started = Instant::now();
        // Mark before IO, including cancellation. Never issue a burst of
        // retries when the catalog is unavailable.
        {
            let mut current = self.snapshot.write();
            current.attempted = Some(started);
            current.last_fetch_failed = true;
        }
        let mut status = None;
        let fetch = async {
            let mut response = service
                .client
                .get(format!("{}/models", service.base()))
                .header(header::AUTHORIZATION, service.authorization.clone())
                .send()
                .await
                .ok()?;
            status = Some(response.status().as_u16());
            if !response.status().is_success() {
                return None;
            }
            let mut data = Vec::new();
            while let Some(chunk) = response.chunk().await.ok()? {
                if data.len().saturating_add(chunk.len()) > MAX_BODY {
                    return None;
                }
                data.extend_from_slice(&chunk);
            }
            parse(&data)
        };
        let models = tokio::time::timeout(Duration::from_secs(2), fetch)
            .await
            .ok()
            .flatten();
        let mut current = self.snapshot.write();
        if let Some(models) = models {
            current.models = models;
            current.last_fetch_failed = false;
        }
        Some(json!({
            "started":true, "started_at_ms":started_at_ms, "elapsed_ms":started.elapsed().as_millis(),
            "status_code":status, "updated":!current.last_fetch_failed, "count":current.models.len()
        }))
    }
}

fn parse(data: &[u8]) -> Option<Vec<String>> {
    #[derive(Deserialize)]
    struct Model {
        id: String,
    }
    #[derive(Deserialize)]
    struct Listing {
        data: Vec<Model>,
    }
    let listing: Listing = serde_json::from_slice(data).ok()?;
    let mut models: Vec<_> = listing
        .data
        .into_iter()
        .map(|m| m.id)
        .filter(|id| FamilyMapping::claude_version(id).is_some())
        .collect();
    models.sort_unstable();
    models.dedup();
    (1..=128).contains(&models.len()).then_some(models)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn liftgate_maps_the_original_family_to_the_latest_stable_version_or_override() {
        let catalog = Catalog::default();
        let bundled = catalog.view();
        assert_eq!(
            bundled["models"]
                .as_array()
                .expect("bundled Claude Code catalog")
                .len(),
            3
        );
        assert_eq!(bundled["latest"]["opus"], "claude-opus-5-6");
        assert_eq!(bundled["latest"]["sonnet"], "claude-sonnet-5-6");
        assert!(bundled["latest"].get("fable").is_none());
        for original in
            ["Opus5.6", "Claude Opus 5.6", "claude-5-6-opus", "ClaudeOpus56", "fable-5.2"]
        {
            assert_eq!(catalog.select(Choice::new(&[], original)).0, "claude-opus-5-6");
        }
        assert!(!catalog.supports("latest:fable"));
        assert!(!catalog.supports("claude-fable-5-2"));
        let input = br#"{"data":[{"id":"claude-sonnet-5-6"},{"id":"claude-opus-5-9"},{"id":"claude-opus-5-10"},{"id":"claude-opus-8-1-preview"},{"id":"custom:claude-opus-7-0"},{"id":"claude-haiku-6-1"}]}"#;
        catalog.snapshot.write().models = parse(input).expect("catalog");
        for (original, model) in [
            ("claude-opus-4-8", "claude-opus-5-10"),
            ("claude-fable-5.2", "claude-opus-5-10"),
            ("haiku", "claude-haiku-6-1"),
            ("anthropic/claude-sonnet-4-5", MODEL),
            ("gpt-5.6-sol", MODEL),
            ("unknown", MODEL),
        ] {
            assert_eq!(catalog.select(Choice::new(&[], original)).0, model);
        }
        let rules = [
            FamilyMapping {
                destination: PROVIDER.into(),
                family: ModelFamily::GptSol,
                target: "latest:haiku".into(),
            },
            FamilyMapping {
                destination: PROVIDER.into(),
                family: ModelFamily::Fable,
                target: "claude-fable-5-2".into(),
            },
            FamilyMapping {
                destination: PROVIDER.into(),
                family: ModelFamily::Opus,
                target: "latest:sonnet".into(),
            },
        ];
        assert_eq!(catalog.select(Choice::new(&rules, "gpt-6.1-sol")).0, "claude-haiku-6-1");
        let fixed = Choice::new(&rules, "fable");
        assert!(catalog.select(fixed).0.is_empty());
        assert!(!catalog.supports("claude-opus-5-6"));
        assert!(catalog.supports("claude-opus-5-9"));
        assert_eq!(catalog.select(Choice::new(&rules, "opus")).0, MODEL);
        let view = catalog.view();
        assert_eq!(view["sources"]["opus"], "instance");
        assert_eq!(view["sources"]["sonnet"], "instance");
        assert_eq!(view["defaults"]["fable"], "latest:opus");
        catalog.mark_fresh();
        catalog
            .snapshot
            .write()
            .models
            .push("claude-fable-5-2".into());
        assert!(catalog.supports("latest:fable"));
        assert_eq!(catalog.select(Choice::new(&rules, "fable")).0, "claude-fable-5-2");
        catalog.snapshot.write().last_fetch_failed = true;
        assert!(!catalog.supports("latest:fable"));
        assert!(catalog.view()["latest"].get("fable").is_none());
        catalog
            .snapshot
            .write()
            .models
            .retain(|id| !id.starts_with("claude-sonnet-"));
        assert!(catalog.select(Choice::new(&[], "sonnet")).0.is_empty());
        assert_eq!(catalog.view()["sources"]["opus"], "last_good");
        assert!(parse(b"{}").is_none());
    }
}
