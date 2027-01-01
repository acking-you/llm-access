//! Kiro Runtime capability discovery from the current IDE control-plane API.

use std::{
    borrow::Cow,
    collections::HashMap,
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, Instant},
};

use anyhow::{bail, Context};
use llm_access_core::store::{KiroCatalogOrigin, ProviderKiroRoute, ProviderRouteStore};
use llm_access_kiro::{
    anthropic::{
        converter::{has_thinking_tags, legacy_thinking_prefix, EffortSchemaPath},
        types::MessagesRequest,
    },
    canonical::{Conversation, EffectiveRequest, Protocol, Reasoning, UserPart},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[cfg(test)]
use super::kiro_feature_config::clear_kiro_feature_config_cache_for_tests;
use super::{
    client::provider_client, kiro_feature_config::resolve_kiro_feature_config,
    kiro_model::translate_kiro_thinking_budget, kiro_protocol::add_kiro_control_plane_headers,
};
use crate::kiro_refresh;

pub(crate) mod claude_access;
pub(super) mod discovery;
pub(super) mod pool_catalog;
pub(super) static CATALOG_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

const KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL_ENV: &str = "KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL";
const CAPABILITY_CACHE_TTL: Duration = Duration::from_secs(5 * 60);
const CAPABILITY_FAILURE_CACHE_TTL: Duration = Duration::from_secs(60);
const CAPABILITY_STALE_SUCCESS_TTL: Duration = Duration::from_secs(24 * 60 * 60);
const MAX_MODEL_PAGES: usize = 10;
const CONTROL_PLANE_MAX_ATTEMPTS: usize = 3;
const CONTROL_PLANE_RETRY_BASE_DELAY: Duration = Duration::from_millis(200);

#[derive(Debug, Clone)]
pub(super) struct KiroRuntimeCapabilities {
    pub suspension: Option<super::kiro_suspension::Outcome>,
    pub create_response_enabled: bool,
    pub auxiliary_create_response_enabled: bool,
    pub stall_reasoning_retry_enabled: bool,
    pub stall_tool_continuation_enabled: bool,
    pub system_prompt_field_enabled: bool,
    pub empty_response_retry_enabled: bool,
    pub truncated_response_retry_enabled: bool,
    pub stream_error_retry_enabled: bool,
    pub stream_idle_watchdog_enabled: bool,
    pub auth_expiry_retry_enabled: bool,
    pub user_agent_refactoring_enabled: bool,
    pub effort_schema_path: Option<EffortSchemaPath>,
    pub effort_levels: Vec<String>,
    pub default_effort_level: Option<String>,
    pub thinking_toggleable: bool,
    pub model: Option<AvailableModel>,
    pub catalog_available: bool,
}

impl KiroRuntimeCapabilities {
    pub(super) fn latest_defaults() -> Self {
        Self {
            // Kiro IDE 1.2.56 uses these values when featureConfiguration is
            // unavailable; account-scoped values override them at runtime.
            create_response_enabled: false,
            auxiliary_create_response_enabled: false,
            stall_reasoning_retry_enabled: true,
            stall_tool_continuation_enabled: true,
            system_prompt_field_enabled: false,
            empty_response_retry_enabled: true,
            truncated_response_retry_enabled: true,
            stream_error_retry_enabled: true,
            stream_idle_watchdog_enabled: true,
            auth_expiry_retry_enabled: true,
            user_agent_refactoring_enabled: false,
            effort_schema_path: None,
            effort_levels: Vec::new(),
            default_effort_level: None,
            thinking_toggleable: false,
            model: None,
            suspension: None,
            catalog_available: false,
        }
    }

    pub(super) fn prepare_reasoning<'a>(
        &self,
        request: &'a MessagesRequest,
        implicit_model_effort: Option<&str>,
        conversation: Arc<Conversation>,
    ) -> Result<(Cow<'a, MessagesRequest>, EffectiveRequest), String> {
        let mut request = Cow::Borrowed(request);
        if self.effort_schema_path.is_some()
            && request
                .thinking
                .as_ref()
                .is_some_and(|thinking| thinking.thinking_type == "enabled")
        {
            translate_kiro_thinking_budget(request.to_mut(), Some(&self.effort_levels));
        }
        let effort = self.request_effort(&request, implicit_model_effort)?;
        if let (Some(preferred), Some(resolved)) = (implicit_model_effort, effort.as_deref()) {
            if preferred != resolved {
                tracing::info!(
                    model = %request.model,
                    preferred_effort = %preferred,
                    resolved_effort = %resolved,
                    "Kiro model default effort was not advertised; using upstream default"
                );
            }
        }
        let mut plan =
            EffectiveRequest::new(conversation, Protocol::select(self.create_response_enabled));
        plan.system_field = self.system_prompt_field_enabled;
        plan.controls = self.reasoning(&request, effort.as_deref());
        if plan.controls.is_empty()
            && !plan
                .conversation
                .current
                .iter()
                .any(|part| matches!(part, UserPart::Text(text) if has_thinking_tags(text)))
        {
            plan.thinking_prefix = legacy_thinking_prefix(&request);
        }
        Ok((request, plan))
    }

    pub(super) fn request_effort(
        &self,
        request: &MessagesRequest,
        implicit_model_effort: Option<&str>,
    ) -> Result<Option<String>, String> {
        let thinking_type = request
            .thinking
            .as_ref()
            .map(|thinking| thinking.thinking_type.as_str());
        let thinking_disabled = self.thinking_toggleable && thinking_type == Some("disabled");
        if (thinking_type != Some("adaptive") && !thinking_disabled)
            || self.effort_schema_path.is_none()
        {
            return Ok(None);
        }
        let request_effort = request
            .output_config
            .as_ref()
            .and_then(|config| config.effort.as_deref())
            .map(str::to_string);
        // Keep the API's passthrough/default policy: disabling thinking alone
        // does not invent an effort preference from the IDE's UI defaults.
        if thinking_disabled && request_effort.is_none() {
            return Ok(None);
        }
        let effort = if let Some(preferred) = implicit_model_effort {
            if self.effort_levels.iter().any(|level| level == preferred) {
                preferred.to_string()
            } else {
                self.default_effort_level
                    .clone()
                    .or_else(|| self.effort_levels.first().cloned())
                    .ok_or_else(|| {
                        "Kiro model advertised an empty adaptive effort schema".to_string()
                    })?
            }
        } else {
            request_effort
                .or_else(|| self.default_effort_level.clone())
                .or_else(|| self.effort_levels.first().cloned())
                .ok_or_else(|| {
                    "Kiro model advertised an empty adaptive effort schema".to_string()
                })?
        };
        // Kiro 1.1.70's request builder caps these levels when thinking is off.
        // Ordering comes from the advertised schema, not a hard-coded ranking.
        if thinking_disabled && matches!(effort.as_str(), "xhigh" | "max") {
            return Ok(self
                .effort_levels
                .iter()
                .rev()
                .find(|level| !matches!(level.as_str(), "xhigh" | "max"))
                .cloned());
        }
        if !self.effort_levels.iter().any(|level| level == &effort) {
            return Err(format!(
                "effort `{effort}` is not supported by this Kiro model; allowed values: {}",
                self.effort_levels.join(", ")
            ));
        }
        Ok(Some(effort))
    }

    fn reasoning(&self, request: &MessagesRequest, effort: Option<&str>) -> Reasoning {
        let toggle = request.thinking.as_ref().filter(|thinking| {
            self.thinking_toggleable
                && matches!(thinking.thinking_type.as_str(), "disabled" | "adaptive")
        });
        // Responses requires an explicit supported type for a summary.
        let summary = toggle
            .and_then(|t| t.display.as_deref())
            .filter(|display| self.create_response_enabled && !display.is_empty())
            .and_then(|display| self.thinking_display(display))
            .map(str::to_owned);
        Reasoning {
            mode: toggle.map(|t| t.thinking_type.clone()),
            effort: self.effort_schema_path.and(effort).map(str::to_owned),
            summary,
            effort_path: self.effort_schema_path.unwrap_or_default(),
        }
    }

    #[cfg(test)]
    fn additional_model_request_fields(
        &self,
        request: &MessagesRequest,
        effort: Option<&str>,
    ) -> Option<Value> {
        llm_access_kiro::canonical::generate::model_fields(&self.reasoning(request, effort))
    }

    fn thinking_display<'a>(&self, requested: &'a str) -> Option<&'a str> {
        let schema = self
            .model
            .as_ref()
            .and_then(|model| model.additional_model_request_fields_schema.as_ref());
        let parsed = schema
            .and_then(Value::as_str)
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
        let levels = parsed
            .as_ref()
            .or(schema)
            .and_then(|schema| schema.pointer("/properties/thinking/properties/display/enum"))
            .and_then(Value::as_array);
        let supported = |value: &str| {
            levels.map_or_else(
                || matches!(value, "summarized" | "omitted"),
                |levels| levels.iter().any(|level| level.as_str() == Some(value)),
            )
        };
        if supported(requested) {
            Some(requested)
        } else if requested == "updates" && supported("summarized") {
            // The Anthropic client requests visible thinking updates. Kiro's
            // Responses schema represents that visibility as a summary.
            Some("summarized")
        } else {
            None
        }
    }
}

#[derive(Clone)]
struct CachedCapabilities {
    // A force refresh changes this even when the model ID stays the same.
    // A prior schema or a failed lookup cannot mask the new observation.
    directory_at: Option<Instant>,
    success: Option<TimedCapabilitySuccess>,
    failure: Option<TimedCapabilityFailure>,
}

#[derive(Clone)]
struct TimedCapabilitySuccess {
    value: KiroRuntimeCapabilities,
    resolved_at: Instant,
}

#[derive(Clone)]
struct TimedCapabilityFailure {
    message: String,
    resolved_at: Instant,
}

static CAPABILITY_CACHE: LazyLock<Mutex<HashMap<String, CachedCapabilities>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(test)]
pub(super) fn clear_kiro_runtime_capability_cache_for_tests() {
    CAPABILITY_CACHE
        .lock()
        .expect("Kiro capability cache lock")
        .clear();
    MODEL_CATALOG_CACHE.lock().expect("catalog cache").clear();
    clear_kiro_feature_config_cache_for_tests();
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ListAvailableModelsResponse {
    #[serde(default)]
    pub models: Vec<AvailableModel>,
    #[serde(skip_serializing)]
    next_token: Option<String>,
    #[serde(
        default,
        rename(deserialize = "defaultModel"),
        deserialize_with = "deserialize_default_model"
    )]
    pub default_model_id: Option<String>,
}

fn deserialize_default_model<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct DefaultModel {
        model_id: String,
    }
    Ok(Option::<DefaultModel>::deserialize(deserializer)?.map(|model| model.model_id))
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AvailableModel {
    pub model_id: String,
    pub model_name: Option<String>,
    pub description: Option<String>,
    pub model_provider: Option<String>,
    pub rate_multiplier: Option<f64>,
    pub rate_unit: Option<String>,
    pub token_limits: Option<ModelTokenLimits>,
    pub additional_model_request_fields_schema: Option<Value>,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_list",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub disclaimers: Vec<ModelDisclaimer>,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_list",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub refusal_fallback_models: Vec<RefusalFallbackModel>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub consent_status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub terms_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub consent_description: Option<String>,
}

// The control plane uses both omitted fields and explicit null for optional
// metadata lists. Keep an absent list empty without accepting malformed values.
fn deserialize_optional_list<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Option::<Vec<T>>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub(crate) struct ModelDisclaimer {
    pub r#type: String,
    pub message: String,
}
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RefusalFallbackModel {
    pub model_id: String,
}


#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ModelTokenLimits {
    pub max_input_tokens: Option<u64>,
    pub max_output_tokens: Option<u64>,
}

pub(super) const MODEL_COOLDOWN: Duration = Duration::from_secs(180);
const EMPTY_CATALOG_TTL: Duration = Duration::from_secs(30);

#[derive(Default)]
struct CatalogEntry {
    refresh: tokio::sync::Mutex<()>,
    state: Mutex<CatalogState>,
}

#[derive(Default)]
struct CatalogState {
    // Daily inventories are shared by all keys. An explicit model rejection
    // has an independent short deadline and overrides a positive listing.
    daily: bool,
    snapshot: Option<(Instant, ListAvailableModelsResponse)>,
    // Snapshot before removing a runtime-rejected model. Losing just one
    // Claude model does not make this a non-Claude account.
    listing: claude_access::Listing,
    // Persistent membership is independent of the short-lived schema cache.
    pool_inventory: Option<pool_catalog::Inventory>,
    pool_lookup_at: Option<Instant>,
    // Runtime rejections override even a recently advertised model.
    rejected: HashMap<String, Instant>,
    // This internal model is absent from public directories. Only explicit
    // INVALID_MODEL_ID responses can establish or extend its cooldown.
    classifier_rejection: Option<(Instant, Duration)>,
}

impl CatalogState {
    fn publish(&mut self, now: Instant, catalog: &ListAvailableModelsResponse) {
        self.daily = claude_access::rotation::configured() && !catalog.models.is_empty();
        self.rejected
            .retain(|_, at| now.saturating_duration_since(*at) < MODEL_COOLDOWN);
        self.listing = claude_access::Listing::from_catalog(catalog);
        if !catalog.models.is_empty() {
            self.pool_inventory =
                Some(pool_catalog::Inventory::live(now, self.listing.has_claude(), catalog));
        }
        self.snapshot = Some((now, catalog.clone()));
    }

    fn directory_ttl(&self, otherwise: Duration) -> Duration {
        if self.daily {
            claude_access::rotation::INVENTORY_TTL
        } else {
            otherwise
        }
    }

    fn availability(&self, model: &str, now: Instant) -> Option<bool> {
        if model == super::kiro_decision::MODEL {
            return self
                .classifier_rejection
                .filter(|(at, delay)| now.saturating_duration_since(*at) < *delay)
                .map(|_| false);
        }
        if self
            .rejected
            .get(model)
            .is_some_and(|at| now.duration_since(*at) < MODEL_COOLDOWN)
        {
            return Some(false);
        }
        let (at, catalog) = self.snapshot.as_ref()?;
        let mut listed = false;
        for item in catalog.models.iter().filter(|item| item.model_id == model) {
            // Repeated pages cannot override a stricter consent requirement.
            if !consent_granted(item) {
                return (now.saturating_duration_since(*at) < self.directory_ttl(MODEL_COOLDOWN))
                    .then_some(false);
            }
            listed = true;
        }
        if listed
            && model.starts_with("claude-")
            && self
                .pool_inventory
                .as_ref()
                .is_some_and(|inventory| inventory.restricted(model))
        {
            return (now.saturating_duration_since(*at) < self.directory_ttl(MODEL_COOLDOWN))
                .then_some(false);
        }
        if !listed && self.rejected.contains_key(model) {
            // One upstream rejection contradicted the directory. Recheck
            // only on real traffic once its three minutes have elapsed.
            return None;
        }
        let ttl = self.directory_ttl(if listed { CAPABILITY_CACHE_TTL } else { MODEL_COOLDOWN });
        (now.duration_since(*at) < ttl).then_some(listed)
    }

    fn reject(&mut self, model: &str, now: Instant) -> Duration {
        if model == super::kiro_decision::MODEL {
            let mut backoff = MODEL_COOLDOWN;
            if let Some((at, delay)) = self.classifier_rejection {
                let age = now.saturating_duration_since(at);
                // Concurrent responses from one probe window count once.
                if age < delay {
                    return delay - age;
                }
                if age < Duration::from_secs(7200) {
                    backoff =
                        (delay * 2).clamp(Duration::from_secs(900), Duration::from_secs(3600));
                }
            }
            self.classifier_rejection = Some((now, backoff));
            return backoff;
        }
        // The filtered snapshot no longer includes a rejected ID. Preserve
        // that one-shot recheck marker across unrelated rejections, until
        // publish() replaces the snapshot. Only original listings qualify.
        self.rejected.retain(|id, at| {
            now.saturating_duration_since(*at) < MODEL_COOLDOWN
                || (id != model
                    && self
                        .snapshot
                        .as_ref()
                        .is_some_and(|(sample, _)| *sample <= *at)
                    && self
                        .pool_inventory
                        .as_ref()
                        .is_some_and(|i| i.advertised(id)))
        });
        self.rejected.entry(model.to_owned()).or_insert(now);
        // At expiry the rejected model must be rediscovered, even if its
        // positive directory would otherwise still be fresh.
        if let Some((_, catalog)) = &mut self.snapshot {
            catalog.models.retain(|item| item.model_id != model);
        }
        MODEL_COOLDOWN
    }

    fn confirm_classifier(&mut self, started: Instant) {
        if self
            .classifier_rejection
            .is_some_and(|(at, _)| at <= started)
        {
            self.classifier_rejection = None;
        }
    }
}

static MODEL_CATALOG_CACHE: LazyLock<Mutex<HashMap<String, Arc<CatalogEntry>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

pub(super) fn catalog_key(route: &ProviderKiroRoute) -> String {
    catalog_key_for(&route.routing_identity, &route.api_region, route.profile_arn.as_deref())
}

pub(super) fn consent_granted(model: &AvailableModel) -> bool {
    model.consent_status.as_deref().is_none_or(|status| {
        matches!(
            status.to_ascii_uppercase().as_str(),
            "NOT_REQUIRED" | "ACCEPTED" | "GRANTED" | "CONSENTED" | "APPROVED" | ""
        )
    })
}

fn catalog_key_for(identity: &str, region: &str, profile: Option<&str>) -> String {
    format!(
        "{}\0{}\0{}\0{}",
        identity,
        region,
        profile.unwrap_or_default(),
        control_plane_base_url(region)
    )
}

fn catalog_entry(route: &ProviderKiroRoute) -> Arc<CatalogEntry> {
    entry_by_key(catalog_key(route))
}

fn entry_by_key(key: String) -> Arc<CatalogEntry> {
    MODEL_CATALOG_CACHE
        .lock()
        .expect("model catalog cache")
        .entry(key)
        .or_default()
        .clone()
}

pub(super) fn review_membership(
    route: &ProviderKiroRoute,
    policy: &llm_access_core::store::kiro_review::Policy,
) -> Option<(llm_access_core::store::kiro_review::Membership, pool_catalog::Evidence)> {
    let entry = MODEL_CATALOG_CACHE
        .lock()
        .ok()?
        .get(&catalog_key(route))?
        .clone();
    let state = entry.state.lock().ok()?;
    state.review_membership(Instant::now(), policy)
}

pub(super) fn model_available(route: &ProviderKiroRoute, model: &str) -> Option<bool> {
    let entry = MODEL_CATALOG_CACHE
        .lock()
        .ok()?
        .get(&catalog_key(route))?
        .clone();
    let state = entry.state.lock().ok()?;
    state.availability(model, Instant::now())
}

/// A model switch may only use the current account's actual directory. A
/// persisted pool projection lacks consent/schema details for this purpose.
pub(super) fn live_models(route: &ProviderKiroRoute) -> Option<Vec<AvailableModel>> {
    let entry = MODEL_CATALOG_CACHE
        .lock()
        .ok()?
        .get(&catalog_key(route))?
        .clone();
    let state = entry.state.lock().ok()?;
    let (_, catalog) = state.snapshot.as_ref()?;
    Some(catalog.models.clone())
}

pub(super) fn confirm_classifier(route: &ProviderKiroRoute, started: Instant) {
    catalog_entry(route)
        .state
        .lock()
        .expect("catalog state")
        .confirm_classifier(started);
}

pub(super) fn reject_model(route: &ProviderKiroRoute, model: &str) -> Duration {
    let cooldown = catalog_entry(route)
        .state
        .lock()
        .expect("catalog state")
        .reject(model, Instant::now());
    CAPABILITY_CACHE
        .lock()
        .expect("capability cache")
        .remove(&format!("{}\0{model}", catalog_key(route)));
    cooldown
}

/// Discovery outside normal dispatch must share the exact same identity
/// budget as generation. A selected dispatch already owns this lease.
pub(super) fn discovery_lease(
    scheduler: &Arc<llm_access_kiro::scheduler::KiroRequestScheduler>,
    route: &ProviderKiroRoute,
) -> Option<llm_access_kiro::scheduler::KiroRequestLease> {
    if scheduler
        .cooldown_for_account(&route.routing_identity)
        .is_some()
    {
        return None;
    }
    scheduler
        .try_acquire(
            &route.routing_identity,
            route
                .account_request_max_concurrency
                .unwrap_or(llm_access_core::store::DEFAULT_KIRO_CHANNEL_MAX_CONCURRENCY),
            route
                .account_request_min_start_interval_ms
                .unwrap_or(llm_access_core::store::DEFAULT_KIRO_CHANNEL_MIN_START_INTERVAL_MS),
            Instant::now(),
        )
        .ok()
}

pub(super) async fn resolve_kiro_model_catalog(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
    target: Option<&str>,
    rpm: &super::RpmLimiter,
) -> anyhow::Result<Option<ListAvailableModelsResponse>> {
    resolve_catalog(route, route_store, target, false, rpm).await
}

pub(super) async fn refresh_review_catalog(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
    rpm: &super::RpmLimiter,
) -> anyhow::Result<()> {
    resolve_catalog(route, route_store, None, true, rpm).await?;
    Ok(())
}

async fn resolve_catalog(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
    target: Option<&str>,
    review: bool,
    rpm: &super::RpmLimiter,
) -> anyhow::Result<Option<ListAvailableModelsResponse>> {
    if control_plane_isolated() {
        return Ok(None);
    }
    let entry = catalog_entry(route);
    let _refresh = entry.refresh.lock().await;
    {
        let state = entry.state.lock().expect("catalog state");
        if let Some((at, catalog)) = &state.snapshot {
            let fresh = match target {
                Some(model) => state.availability(model, Instant::now()).is_some(),
                None => {
                    at.elapsed()
                        < if catalog.models.is_empty() {
                            EMPTY_CATALOG_TTL
                        } else {
                            state.directory_ttl(if review { MODEL_COOLDOWN } else { CAPABILITY_CACHE_TTL })
                        }
                },
            };
            if fresh {
                return Ok(Some(catalog.clone()));
            }
        }
    }
    let catalog = tokio::time::timeout(
        Duration::from_secs(30),
        fetch_model_catalog(route, route_store, &claude_access::CatalogBudget::new(route, rpm), KiroCatalogOrigin::Request),
    )
    .await??;
    let mut state = entry.state.lock().expect("catalog state");
    let now = Instant::now();
    state.publish(now, &catalog);
    if let Some(model) = target.filter(|id| {
        *id != super::kiro_decision::MODEL
            && !state.daily
            && !catalog.models.iter().any(|item| item.model_id == *id)
    }) {
        state.reject(model, now);
    }
    Ok(Some(catalog))
}

/// An explicit sync serializes with discovery and publishes only a complete
/// result.
pub(crate) async fn fetch_kiro_model_catalog_for_sync(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
    provider: &super::ProviderState,
) -> anyhow::Result<ListAvailableModelsResponse> {
    if control_plane_isolated() {
        bail!("the Kiro control plane is disabled because the Runtime upstream is overridden without {KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL_ENV}");
    }
    let _lease = discovery_lease(&provider.kiro_request_scheduler, route)
        .context("Kiro catalog account busy or cooling down")?;
    let entry = catalog_entry(route);
    let _refresh = entry.refresh.lock().await;
    let catalog = fetch_model_catalog(
        route,
        route_store,
        &claude_access::CatalogBudget::new(route, &provider.rpm_limiter),
        KiroCatalogOrigin::Manual,
    )
    .await?;
    entry
        .state
        .lock()
        .expect("catalog state")
        .publish(Instant::now(), &catalog);
    Ok(catalog)
}

/// An explicitly replaced Runtime must not contact an unrelated production
/// control plane. Integrators can supply the corresponding management URL.
fn control_plane_isolated() -> bool {
    (std::env::var_os("KIRO_RUNTIME_UPSTREAM_BASE_URL").is_some()
        || std::env::var_os("KIRO_UPSTREAM_BASE_URL").is_some())
        && std::env::var_os(KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL_ENV).is_none()
}

pub(super) async fn resolve_kiro_runtime_capabilities(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
    model_id: &str,
    rpm: &super::RpmLimiter,
) -> Result<KiroRuntimeCapabilities, String> {
    let cache_key = format!("{}\0{model_id}", catalog_key(route));
    let unavailable = || KiroRuntimeCapabilities {
        catalog_available: true,
        ..KiroRuntimeCapabilities::latest_defaults()
    };
    if model_available(route, model_id) == Some(false) {
        return Ok(unavailable());
    }
    let entry = catalog_entry(route);
    let directory_at = || {
        entry
            .state
            .lock()
            .expect("catalog state")
            .snapshot
            .as_ref()
            .map(|(at, _)| *at)
    };
    if let Some(value) = cached_capabilities(&cache_key, directory_at()) {
        // An expired negative snapshot must not resurrect an older positive.
        if value.is_err()
            || model_available(route, model_id) == Some(true)
            || control_plane_isolated()
        {
            return value;
        }
    }
    // Fetch the catalog first. A miss requires no feature or inference call.
    let result = resolve_kiro_model_catalog(route, route_store, Some(model_id), rpm).await;
    if result
        .as_ref()
        .is_err_and(|err| err.is::<claude_access::Limited>())
    {
        // Quota exhaustion is neither a capability result nor a health signal.
        return Err("Kiro catalog rate limit".to_string());
    }
    let observed = directory_at();
    let result = match result {
        Ok(catalog) => {
            if model_available(route,model_id)==Some(false) {
                CAPABILITY_CACHE.lock().expect("capability cache").remove(&cache_key);
                return Ok(unavailable());
            }
            // Bind this schema to the same snapshot used by the consent
            // check. A concurrent explicit refresh may have replaced it.
            let selected = catalog.as_ref().and_then(|_| {
                let state = entry.state.lock().expect("catalog state");
                let (_, latest) = state.snapshot.as_ref()?;
                latest.models.iter().find(|model| model.model_id == model_id).cloned()
            });
            let mut capabilities = resolve_kiro_runtime_features(route, route_store).await;
            if capabilities.suspension.is_some() {
                return Ok(capabilities);
            }
            capabilities.catalog_available = catalog.is_some();
            capabilities.model = selected;
            if let Some(schema) = capabilities
                .model
                .as_ref()
                .and_then(|model| model.additional_model_request_fields_schema.as_ref())
            {
                capabilities.thinking_toggleable = thinking_toggleable_schema(schema);
                if let Some(effort) = effort_schema(schema) {
                    capabilities.effort_schema_path = Some(effort.path);
                    capabilities.effort_levels = effort.levels;
                    capabilities.default_effort_level = effort.default_level;
                }
            }
            Ok(capabilities)
        },
        Err(err) => {
            if let Some(outcome) = err.downcast_ref::<super::kiro_suspension::Outcome>() {
                return Ok(KiroRuntimeCapabilities {
                    suspension: Some(*outcome),
                    ..KiroRuntimeCapabilities::latest_defaults()
                });
            }
            let error = format!("{err:#}");
            tracing::warn!(
                account = %route.account_name,
                model = %model_id,
                error = %error,
                "failed to resolve Kiro model capabilities"
            );
            Err(format!(
                "failed to resolve AWS Bedrock model capabilities: {}",
                super::kiro_error::rebrand_kiro_for_user(&error)
            ))
        },
    };
    if directory_at() != observed {
        return result;
    }
    cache_capability_result(cache_key, observed, result)
}

/// Resolves request-wide Runtime flags without requiring model capability
/// discovery. Kiro applies these flags to every conversation, while the model
/// schema endpoint is needed for model-specific thinking and effort controls.
pub(super) async fn resolve_kiro_runtime_features(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
) -> KiroRuntimeCapabilities {
    let mut capabilities = KiroRuntimeCapabilities::latest_defaults();
    let feature_config = resolve_kiro_feature_config(route, route_store).await;
    capabilities.suspension = feature_config.suspension;
    capabilities.create_response_enabled = feature_config.create_response_enabled.unwrap_or(false);
    capabilities.auxiliary_create_response_enabled = capabilities.create_response_enabled
        && feature_config
            .auxiliary_create_response_enabled
            .unwrap_or(false);
    capabilities.stall_reasoning_retry_enabled =
        feature_config.stall_reasoning_retry_enabled.unwrap_or(true);
    capabilities.stall_tool_continuation_enabled = feature_config
        .stall_tool_continuation_enabled
        .unwrap_or(true);
    capabilities.system_prompt_field_enabled = feature_config
        .system_prompt_field_enabled
        .unwrap_or(capabilities.system_prompt_field_enabled);
    capabilities.empty_response_retry_enabled = feature_config
        .empty_response_retry_enabled
        .unwrap_or(capabilities.empty_response_retry_enabled);
    capabilities.truncated_response_retry_enabled = feature_config
        .truncated_response_retry_enabled
        .unwrap_or(capabilities.truncated_response_retry_enabled);
    capabilities.stream_error_retry_enabled = feature_config
        .stream_error_retry_enabled
        .unwrap_or(capabilities.stream_error_retry_enabled);
    capabilities.stream_idle_watchdog_enabled = feature_gate(
        "KIRO_FEATURE_STREAM_IDLE_WATCHDOG_ENABLED",
        feature_config.stream_idle_watchdog_enabled,
        true,
    );
    capabilities.auth_expiry_retry_enabled = feature_gate(
        "KIRO_FEATURE_AUTH_EXPIRY_RETRY_ENABLED",
        feature_config.auth_expiry_retry_enabled,
        true,
    );
    capabilities.user_agent_refactoring_enabled = feature_gate(
        "KIRO_FEATURE_USER_AGENT_REFACTORING_ENABLED",
        feature_config.user_agent_refactoring_enabled,
        false,
    );
    capabilities
}

fn feature_gate(env: &str, remote: Option<bool>, default: bool) -> bool {
    std::env::var(env)
        .ok()
        .and_then(|value| match value.as_str() {
            "true" | "1" => Some(true),
            "false" | "0" => Some(false),
            _ => None,
        })
        .or(remote)
        .unwrap_or(default)
}

/// A client listing models must not cause a full inventory refresh. Only use
/// the key's routed identities. These observations are for display; inference
/// still checks a cold target and respects separate runtime rejections.
async fn observed_models(
    routes: &[ProviderKiroRoute],
    store: &dyn ProviderRouteStore,
) -> anyhow::Result<Vec<ListAvailableModelsResponse>> {
    let mut catalogs = Vec::new();
    let mut missing = Vec::new();
    for route in routes {
        let snapshot = MODEL_CATALOG_CACHE
            .lock()
            .ok()
            .and_then(|cache| cache.get(&catalog_key(route)).cloned())
            .and_then(|entry| {
                entry
                    .state
                    .lock()
                    .ok()?
                    .snapshot
                    .as_ref()
                    .map(|(_, c)| c.clone())
            });
        if let Some(catalog) = snapshot.filter(|c| !c.models.is_empty()) {
            catalogs.push(catalog);
        } else {
            missing.push(route);
        }
    }
    for batch in missing.chunks(200) {
        let names = batch
            .iter()
            .map(|r| r.account_name.clone())
            .collect::<Vec<_>>();
        let mut history = store.kiro_claude_history(&names).await?;
        for route in batch {
            let key = (
                route.account_name.clone(),
                claude_access::identity_digest(&route.routing_identity),
            );
            let Some(observation) = history.remove(&key).and_then(|h| h.latest) else { continue };
            // Projected historical imports describe Claude, not every
            // non-Claude model. Never treat them as full public catalogs.
            if observation.listed.len() != observation.model_count
                || observation.scope_digest.as_ref().is_some_and(|scope| *scope != claude_access::identity_digest(&catalog_key(route))) {
                continue;
            }
            let mut models = Vec::new();
            for model_id in observation.listed {
                if observation.claude.get(&model_id) == Some(&false) || observation.restricted.contains(&model_id) {
                    continue;
                }
                models.push(AvailableModel {
                    model_id,
                    ..Default::default()
                });
            }
            if !models.is_empty() {
                catalogs.push(ListAvailableModelsResponse {
                    models,
                    ..Default::default()
                });
            }
        }
    }
    Ok(catalogs)
}

/// Lists models visible to this key's routed accounts. Managed aliases retain
/// their own names/prompts while capabilities come from the upstream target.
impl super::ProviderState {
    pub(crate) async fn console_catalog(
        &self,
        key: &llm_access_core::store::AuthenticatedKey,
    ) -> anyhow::Result<Value> {
        let (models, observed) = models_for_key(key, &self.dispatch_deps(), true).await?;
        let items = models
            .get("data")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|entry| {
                let id = entry.get("id")?.as_str()?;
                Some(serde_json::json!({
                    "id":id, "name":entry.get("display_name").and_then(Value::as_str).unwrap_or(id),
                    "context_window":entry.get("context_window").and_then(Value::as_u64),
                    "default":entry.get("is_default").and_then(Value::as_bool).unwrap_or(false),
                    "multiplier":entry.get("rate_multiplier").and_then(Value::as_f64),
                }))
            })
            .collect::<Vec<_>>();
        Ok(serde_json::json!({"models":items, "observed":observed}))
    }
}

pub(super) async fn public_models(
    key: &llm_access_core::store::AuthenticatedKey,
    deps: &super::ProviderDispatchDeps,
) -> anyhow::Result<Value> {
    models_for_key(key, deps, false)
        .await
        .map(|(value, _)| value)
}

async fn models_for_key(
    key: &llm_access_core::store::AuthenticatedKey,
    deps: &super::ProviderDispatchDeps,
    snapshot_only: bool,
) -> anyhow::Result<(Value, bool)> {
    use futures_util::StreamExt;
    let mut routes = deps
        .route_store
        .resolve_kiro_route_candidates(key)
        .await?
        .routes;
    if routes.is_empty() {
        return Ok((serde_json::to_value(deps.kiro_model_registry.public_models_response())?,false));
    }
    super::kiro_dispatch::normalize_kiro_limits(&mut routes);
    let mut seen = std::collections::HashSet::new();
    let routes = routes
        .into_iter()
        .filter(|route| seen.insert(route.routing_identity.clone())).collect::<Vec<_>>();
    let nightly = snapshot_only || claude_access::rotation::configured();
    let recorded = if nightly {
        observed_models(&routes, deps.route_store.as_ref()).await?
    } else {
        Vec::new()
    };
    let mut catalogs = futures_util::stream::iter(routes.into_iter().filter(move |_| !nightly))
        .map(|route| async move {
            let Some(_lease) = discovery_lease(&deps.kiro_request_scheduler,&route) else {
                let entry=catalog_entry(&route);
                let state=entry.state.lock().expect("catalog state");
                return state.snapshot.as_ref().filter(|(at,c)| at.elapsed()<if c.models.is_empty(){EMPTY_CATALOG_TTL}else{CAPABILITY_CACHE_TTL}).map(|(_,c)|Some(c.clone())).context("Kiro catalog account busy or cooling down");
            };
            let route = super::route_selection::hydrate_kiro_route_for_dispatch(
                route,
                deps.route_store.as_ref(),
            )
            .await
            .map_err(|_| anyhow::anyhow!("model discovery route could not be hydrated"))?;
            resolve_kiro_model_catalog(&route, deps.route_store.as_ref(), None, &deps.rpm_limiter).await
        })
        .buffer_unordered(4)
        .chain(futures_util::stream::iter(recorded.into_iter().map(|c| Ok(Some(c)))));
    let mut models = std::collections::BTreeMap::new();
    let mut defaults = std::collections::BTreeSet::new();
    let mut isolated_runtime = nightly;
    let mut error = None;
    while let Some(catalog) = catalogs.next().await {
        let catalog = match catalog {
            Ok(value) => value,
            Err(cause) => {
                error = Some(cause);
                continue;
            },
        };
        match catalog {
            Some(catalog) => {
                defaults.extend(catalog.default_model_id);
                for model in catalog.models {
                    models.entry(model.model_id.clone()).or_insert(model);
                }
            },
            None => isolated_runtime = true,
        }
    }
    if models.is_empty() && !isolated_runtime {
        if let Some(error) = error {
            return Err(error);
        }
    }
    if isolated_runtime && models.is_empty() {
        return Ok((serde_json::to_value(deps.kiro_model_registry.public_models_response())?,false));
    }
    let mut data = std::collections::BTreeMap::new();
    for model in models.values() {
        if deps
            .kiro_model_registry
            .resolve(&model.model_id)
            .is_some_and(|managed| !managed.enabled)
        {
            continue;
        }
        data.insert(
            model.model_id.clone(),
            model.public_entry(&model.model_id, None, defaults.contains(&model.model_id)),
        );
    }
    for managed in deps
        .kiro_model_registry
        .list()
        .into_iter()
        .filter(|model| model.enabled)
    {
        let target = deps
            .kiro_model_registry
            .upstream_model_id(&managed.target_model_id)
            .unwrap_or(managed.target_model_id.clone());
        if let Some(model) = models.get(&target) {
            data.insert(
                managed.model_id.clone(),
                model.public_entry(
                    &managed.model_id,
                    Some(&managed.display_name),
                    defaults.contains(&target),
                ),
            );
        }
    }
    Ok((
        serde_json::json!({"object": "list", "data": data.into_values().collect::<Vec<_>>(), "default_model_ids": defaults}),
        true,
    ))
}

impl AvailableModel {
    fn public_entry(&self, id: &str, name: Option<&str>, is_default: bool) -> Value {
        let effort = self
            .additional_model_request_fields_schema
            .as_ref()
            .and_then(effort_schema);
        serde_json::json!({
            "id": id, "object": "model", "type": "model", "created": 0,
            "display_name": name.or(self.model_name.as_deref()).unwrap_or(id),
            "owned_by": self.model_provider.as_deref().unwrap_or("kiro"),
            "description": self.description, "is_default": is_default,
            "max_tokens": self.token_limits.as_ref().and_then(|limits| limits.max_output_tokens),
            "context_window": self.token_limits.as_ref().and_then(|limits| limits.max_input_tokens),
            "token_limits": self.token_limits,
            "rate_multiplier": self.rate_multiplier, "rate_unit": self.rate_unit,
            "effort_levels": effort.as_ref().map(|effort| &effort.levels),
            "default_effort": effort.as_ref().and_then(|effort| effort.default_level.as_ref()),
            "additional_model_request_fields_schema": self.additional_model_request_fields_schema,
            "disclaimers": self.disclaimers, "consent_status": self.consent_status,
            "terms_url": self.terms_url, "consent_description": self.consent_description,
            "refusal_fallback_models": self.refusal_fallback_models,
        })
    }
}

fn cached_capabilities(
    cache_key: &str,
    directory_at: Option<Instant>,
) -> Option<Result<KiroRuntimeCapabilities, String>> {
    let cache = CAPABILITY_CACHE.lock().ok()?;
    let entry = cache
        .get(cache_key)
        .filter(|entry| entry.directory_at == directory_at)?;
    if let Some(success) = entry
        .success
        .as_ref()
        .filter(|success| success.resolved_at.elapsed() < CAPABILITY_CACHE_TTL)
    {
        return Some(Ok(success.value.clone()));
    }
    if let Some(failure) = entry
        .failure
        .as_ref()
        .filter(|failure| failure.resolved_at.elapsed() < CAPABILITY_FAILURE_CACHE_TTL)
    {
        return Some(
            match entry
                .success
                .as_ref()
                .filter(|success| success.resolved_at.elapsed() < CAPABILITY_STALE_SUCCESS_TTL)
            {
                Some(success) => Ok(success.value.clone()),
                None => Err(failure.message.clone()),
            },
        );
    }
    None
}

fn cache_capability_result(
    cache_key: String,
    directory_at: Option<Instant>,
    result: Result<KiroRuntimeCapabilities, String>,
) -> Result<KiroRuntimeCapabilities, String> {
    let Ok(mut cache) = CAPABILITY_CACHE.lock() else {
        return result;
    };
    let now = Instant::now();
    if cache
        .get(&cache_key)
        .is_some_and(|entry| entry.directory_at != directory_at)
    {
        cache.remove(&cache_key);
    }
    match result {
        Ok(value) => {
            cache.insert(cache_key, CachedCapabilities {
                directory_at,
                success: Some(TimedCapabilitySuccess {
                    value: value.clone(),
                    resolved_at: now,
                }),
                failure: None,
            });
            Ok(value)
        },
        Err(message) => {
            let entry = cache
                .entry(cache_key)
                .or_insert_with(|| CachedCapabilities {
                    directory_at,
                    success: None,
                    failure: None,
                });
            entry.failure = Some(TimedCapabilityFailure {
                message: message.clone(),
                resolved_at: now,
            });
            if let Some(success) = entry
                .success
                .as_ref()
                .filter(|success| success.resolved_at.elapsed() < CAPABILITY_STALE_SUCCESS_TTL)
            {
                tracing::warn!(
                    error = %message,
                    stale_age_seconds = success.resolved_at.elapsed().as_secs(),
                    "using last successful AWS Bedrock model capabilities after transient discovery failure"
                );
                return Ok(success.value.clone());
            }
            Err(message)
        },
    }
}

async fn fetch_model_catalog(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
    budget: &claude_access::CatalogBudget<'_>,
    origin: KiroCatalogOrigin,
) -> anyhow::Result<ListAvailableModelsResponse> {
    let context = kiro_refresh::ensure_context_for_route(route, route_store, false).await?;
    let endpoint = control_plane_base_url(context.auth.effective_api_region());
    let client =
        provider_client(route.proxy.as_ref()).context("build Kiro control-plane client")?;
    let mut next_token = None::<String>;
    let mut catalog = ListAvailableModelsResponse::default();
    for _ in 0..MAX_MODEL_PAGES {
        let mut query = vec![("origin", "AI_EDITOR".to_string())];
        if let Some(profile_arn) = context
            .auth
            .profile_arn
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            query.push(("profileArn", profile_arn.to_string()));
        }
        if let Some(token) = next_token.as_deref() {
            query.push(("nextToken", token.to_string()));
        }
        let url = format!("{endpoint}/List-Available-Models");
        let response =
            match send_list_available_models(&client, &url, &query, &context.access_token, &context.auth, Some(budget)).await {
                Err(err) if err.is::<super::kiro_suspension::Denied>() => {
                    return Err(super::kiro_suspension::disable(route, route_store, Some(&context.access_token)).await.into());
                },
                result => result?,
            };
        let page = response
            .json::<ListAvailableModelsResponse>()
            .await
            .context("parse Kiro List-Available-Models")?;
        if page.models.iter().any(|model| model.model_id.trim().is_empty()) {
            bail!("Kiro List-Available-Models returned an empty model id");
        }
        catalog.models.extend(page.models);
        if page.default_model_id.is_some() {
            catalog.default_model_id = page.default_model_id;
        }
        next_token = page.next_token.filter(|token| !token.is_empty());
        if next_token.is_none() {
            // Only a finished pagination sequence is evidence. Observe the raw
            // listing before runtime model rejection can remove entries.
            claude_access::observe(route, route_store, &catalog, origin).await;
            return Ok(catalog);
        }
    }
    bail!("Kiro List-Available-Models exceeded pagination cap")
}

async fn send_list_available_models(
    client: &reqwest::Client,
    url: &str,
    query: &[(&str, String)],
    access_token: &str,
    auth: &llm_access_kiro::auth_file::KiroAuthRecord,
    budget: Option<&claude_access::CatalogBudget<'_>>,
) -> anyhow::Result<reqwest::Response> {
    let mut attempt = 1;
    loop {
        let request = add_kiro_control_plane_headers(
            client
                .get(url)
                .query(query)
                .timeout(Duration::from_secs(15)),
            url,
            access_token,
            auth,
            attempt,
        )?;
        claude_access::rotation::pace().await;
        if let Some(budget) = budget {
            budget.start()?;
        }
        match request.send().await {
            Ok(response) if response.status().is_success() => return Ok(response),
            Ok(response) => {
                let status = response.status();
                let retryable =
                    status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error();
                let body = response.text().await.unwrap_or_default();
                if super::kiro_suspension::detected(status, body.as_bytes()) {
                    return Err(super::kiro_suspension::Denied.into());
                }
                if !retryable || attempt >= CONTROL_PLANE_MAX_ATTEMPTS {
                    bail!("Kiro List-Available-Models failed: {status} {body}");
                }
            },
            Err(err) if attempt >= CONTROL_PLANE_MAX_ATTEMPTS => {
                return Err(err).context("request Kiro List-Available-Models");
            },
            Err(_) => {},
        }
        tokio::time::sleep(CONTROL_PLANE_RETRY_BASE_DELAY * attempt as u32).await;
        attempt += 1;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EffortCapability {
    path: EffortSchemaPath,
    levels: Vec<String>,
    default_level: Option<String>,
}

fn thinking_toggleable_schema(schema: &Value) -> bool {
    let parsed;
    let schema = if let Some(raw) = schema.as_str() {
        let Ok(value) = serde_json::from_str::<Value>(raw) else {
            return false;
        };
        parsed = value;
        &parsed
    } else {
        schema
    };
    schema
        .pointer("/properties/thinking/properties/type/enum")
        .and_then(Value::as_array)
        .is_some_and(|levels| {
            ["disabled", "adaptive"]
                .iter()
                .all(|kind| levels.iter().any(|level| level.as_str() == Some(kind)))
        })
}

fn effort_schema(schema: &Value) -> Option<EffortCapability> {
    let parsed;
    let schema = if let Some(raw) = schema.as_str() {
        parsed = serde_json::from_str::<Value>(raw).ok()?;
        &parsed
    } else {
        schema
    };
    let properties = schema.get("properties")?;
    for (field, path) in [
        ("output_config", EffortSchemaPath::OutputConfig),
        ("reasoning", EffortSchemaPath::Reasoning),
    ] {
        let Some(effort) = properties.pointer(&format!("/{field}/properties/effort")) else {
            continue;
        };
        let Some(levels) = effort.get("enum").and_then(Value::as_array) else {
            continue;
        };
        let levels = levels
            .iter()
            .filter_map(Value::as_str)
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        if levels.is_empty() {
            continue;
        }
        let default_level = effort
            .get("default")
            .and_then(Value::as_str)
            .filter(|value| levels.iter().any(|level| level == value))
            .map(ToString::to_string);
        return Some(EffortCapability {
            path,
            levels,
            default_level,
        });
    }
    None
}

fn control_plane_base_url(region: &str) -> String {
    std::env::var(KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL_ENV)
        .ok()
        .map(|value| value.trim_end_matches('/').to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| default_control_plane_base_url(region))
}

fn default_control_plane_base_url(region: &str) -> String {
    format!("https://management.{region}.kiro.dev")
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use serde_json::Value;

    use super::{
        cache_capability_result, cached_capabilities, default_control_plane_base_url,
        effort_schema, thinking_toggleable_schema, CachedCapabilities, EffortCapability,
        EffortSchemaPath, KiroRuntimeCapabilities, MessagesRequest, TimedCapabilitySuccess,
        CAPABILITY_CACHE, CAPABILITY_CACHE_TTL,
    };

    fn adaptive_request(effort: Option<&str>) -> MessagesRequest {
        let mut value = serde_json::json!({
            "model": "claude-opus-4-6-thinking",
            "max_tokens": 64,
            "messages": [{"role": "user", "content": "hello"}],
            "thinking": {"type": "adaptive"}
        });
        if let Some(effort) = effort {
            value["output_config"] = serde_json::json!({"effort": effort});
        }
        serde_json::from_value(value).expect("adaptive request")
    }

    #[tokio::test]
    async fn model_catalog_retry_exhaustion_returns_last_error_and_stops() {
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };

        use axum::{http::StatusCode, Router};
        for (status, expected_calls) in [
            (StatusCode::INTERNAL_SERVER_ERROR, 3),
            (StatusCode::TOO_MANY_REQUESTS, 3),
            (StatusCode::UNAUTHORIZED, 1),
        ] {
            let calls = Arc::new(AtomicUsize::new(0));
            let observed = calls.clone();
            let app = Router::new().fallback(move || {
                observed.fetch_add(1, Ordering::SeqCst);
                async move { (status, "catalog failure fixture") }
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let url =
                format!("http://{}/List-Available-Models", listener.local_addr().expect("address"));
            let server =
                tokio::spawn(
                    async move { axum::serve(listener, app).await.expect("fixture server") },
                );
            let client = reqwest::Client::builder()
                .no_proxy()
                .build()
                .expect("fixture client");
            let error = super::send_list_available_models(
                &client,
                &url,
                &[],
                "fixture-token",
                &llm_access_kiro::auth_file::KiroAuthRecord {
                    machine_id: Some("a".repeat(64)),
                    ..Default::default()
                },
                None,
            )
            .await
            .expect_err("terminal error");
            assert_eq!(calls.load(Ordering::SeqCst), expected_calls);
            assert!(error.to_string().contains(status.as_str()));
            assert!(error.to_string().contains("catalog failure fixture"));
            server.abort();
        }
    }

    #[test]
    fn default_control_plane_endpoint_matches_current_kiro_ide_override() {
        assert_eq!(
            default_control_plane_base_url("us-east-1"),
            "https://management.us-east-1.kiro.dev"
        );
    }

    #[test]
    fn detects_both_current_effort_schema_paths() {
        let output_config = serde_json::json!({
            "properties": {"output_config": {"properties": {"effort": {
                "enum": ["low", "high"],
                "default": "high"
            }}}}
        });
        assert_eq!(
            effort_schema(&output_config),
            Some(EffortCapability {
                path: EffortSchemaPath::OutputConfig,
                levels: vec!["low".to_string(), "high".to_string()],
                default_level: Some("high".to_string()),
            })
        );

        let reasoning = serde_json::json!({
            "properties": {"reasoning": {"properties": {"effort": {"enum": ["high"]}}}}
        });
        assert_eq!(
            effort_schema(&Value::String(reasoning.to_string())),
            Some(EffortCapability {
                path: EffortSchemaPath::Reasoning,
                levels: vec!["high".to_string()],
                default_level: None,
            })
        );
    }

    #[test]
    fn thinking_toggle_requires_both_advertised_modes() {
        let schema = serde_json::json!({"properties": {"thinking": {"properties": {
            "type": {"enum": ["disabled", "adaptive"], "default": "adaptive"}
        }}}});
        assert!(thinking_toggleable_schema(&schema));
        assert!(thinking_toggleable_schema(&Value::String(schema.to_string())));
        for schema in [
            serde_json::json!({}),
            serde_json::json!("invalid JSON"),
            serde_json::json!({"properties": {"thinking": {"properties": {
                "type": {"enum": ["enabled", "adaptive"]}
            }}}}),
        ] {
            assert!(!thinking_toggleable_schema(&schema));
        }
    }

    #[test]
    fn native_thinking_fields_follow_schema_and_preserve_client_choices() {
        let mut capabilities = KiroRuntimeCapabilities {
            thinking_toggleable: true,
            effort_schema_path: Some(EffortSchemaPath::Reasoning),
            effort_levels: vec!["low".into(), "high".into(), "xhigh".into(), "max".into()],
            default_effort_level: Some("high".into()),
            ..KiroRuntimeCapabilities::latest_defaults()
        };
        for (kind, requested_effort, expected) in [
            (
                "adaptive",
                Some("max"),
                serde_json::json!({
                    "thinking": {"type": "adaptive"}, "reasoning": {"effort": "max"}
                }),
            ),
            ("disabled", None, serde_json::json!({"thinking": {"type": "disabled"}})),
            (
                "disabled",
                Some("low"),
                serde_json::json!({
                    "thinking": {"type": "disabled"}, "reasoning": {"effort": "low"}
                }),
            ),
            (
                "disabled",
                Some("xhigh"),
                serde_json::json!({
                    "thinking": {"type": "disabled"}, "reasoning": {"effort": "high"}
                }),
            ),
            (
                "disabled",
                Some("max"),
                serde_json::json!({
                    "thinking": {"type": "disabled"}, "reasoning": {"effort": "high"}
                }),
            ),
        ] {
            let mut request = adaptive_request(requested_effort);
            request
                .thinking
                .as_mut()
                .expect("thinking fixture")
                .thinking_type = kind.into();
            let effort = capabilities.request_effort(&request, None).expect("effort");
            assert_eq!(
                capabilities.additional_model_request_fields(&request, effort.as_deref()),
                Some(expected),
                "{kind} {requested_effort:?}"
            );
        }

        let mut request = adaptive_request(Some("max"));
        request
            .thinking
            .as_mut()
            .expect("thinking fixture")
            .thinking_type = "disabled".into();
        capabilities.effort_levels = vec!["xhigh".into(), "max".into()];
        assert_eq!(
            capabilities
                .request_effort(&request, None)
                .expect("resolved effort"),
            None
        );
        assert_eq!(
            capabilities.additional_model_request_fields(&request, None),
            Some(serde_json::json!({"thinking": {"type": "disabled"}}))
        );

        capabilities.thinking_toggleable = false;
        assert_eq!(
            capabilities
                .request_effort(&request, None)
                .expect("resolved effort"),
            None
        );
        assert_eq!(capabilities.additional_model_request_fields(&request, None), None);
        capabilities.thinking_toggleable = true;
        request
            .thinking
            .as_mut()
            .expect("thinking fixture")
            .thinking_type = "enabled".into();
        assert_eq!(
            capabilities
                .request_effort(&request, None)
                .expect("resolved effort"),
            None
        );
        assert_eq!(capabilities.additional_model_request_fields(&request, None), None);
        request.thinking = None;
        assert_eq!(capabilities.additional_model_request_fields(&request, None), None);

        // Toggle support does not imply the existence of a native effort field.
        capabilities.effort_schema_path = None;
        let request = adaptive_request(Some("high"));
        assert_eq!(
            capabilities
                .request_effort(&request, None)
                .expect("resolved effort"),
            None
        );
        assert_eq!(
            capabilities.additional_model_request_fields(&request, None),
            Some(serde_json::json!({"thinking": {"type": "adaptive"}}))
        );
    }

    #[test]
    fn thinking_display_obeys_object_and_string_model_schemas() {
        for levels in [
            serde_json::json!(["summarized", "omitted"]),
            serde_json::json!(["updates", "omitted"]),
            serde_json::json!(["omitted"]),
        ] {
            let schema = serde_json::json!({"properties":{"thinking":{"properties":{"display":{"enum":levels}}}}});
            for schema in [schema.clone(), Value::String(schema.to_string())] {
                let capabilities = KiroRuntimeCapabilities {
                    model: Some(serde_json::from_value(serde_json::json!({"modelId":"test", "additionalModelRequestFieldsSchema":schema})).expect("model")),
                    ..KiroRuntimeCapabilities::latest_defaults()
                };
                assert_eq!(capabilities.thinking_display("omitted"), Some("omitted"));
                assert_eq!(capabilities.thinking_display("unknown"), None);
                assert_eq!(
                    capabilities.thinking_display("updates"),
                    if levels
                        .as_array()
                        .expect("levels")
                        .contains(&serde_json::json!("updates"))
                    {
                        Some("updates")
                    } else if levels
                        .as_array()
                        .expect("levels")
                        .contains(&serde_json::json!("summarized"))
                    {
                        Some("summarized")
                    } else {
                        None
                    }
                );
            }
        }
    }

    #[test]
    fn thinking_display_requires_a_supported_type_and_responses() {
        for responses in [false, true] {
            for toggleable in [false, true] {
                for kind in ["adaptive", "disabled", "enabled"] {
                    for display in
                        [None, Some(""), Some("omitted"), Some("summarized"), Some("updates")]
                    {
                        let capabilities = KiroRuntimeCapabilities {
                            create_response_enabled: responses,
                            thinking_toggleable: toggleable,
                            effort_schema_path: Some(EffortSchemaPath::OutputConfig),
                            effort_levels: vec!["medium".into()],
                            ..KiroRuntimeCapabilities::latest_defaults()
                        };
                        let mut request = adaptive_request(Some("medium"));
                        let thinking = request.thinking.as_mut().expect("thinking");
                        thinking.thinking_type = kind.into();
                        thinking.display = display.map(str::to_owned);
                        let effort = capabilities.request_effort(&request, None).expect("effort");
                        let fields = capabilities.reasoning(&request, effort.as_deref());
                        let mut plan = super::EffectiveRequest::new(
                            super::Conversation::single("claude-opus-5.5", "test", "Hello".into()).into(),
                            super::Protocol::Responses,
                        );
                        plan.controls = fields;
                        let wire: Value = serde_json::from_slice(&plan.compile(None).expect("Responses request")).expect("wire body");
                        let mut expected = serde_json::Map::new();
                        if kind == "adaptive" || (kind == "disabled" && toggleable) {
                            expected.insert("effort".into(), serde_json::json!("medium"));
                        }
                        if toggleable && kind != "enabled" {
                            expected.insert("type".into(), serde_json::json!(kind));
                            if let Some(display) =
                                display.filter(|display| responses && !display.is_empty())
                            {
                                let display =
                                    if display == "updates" { "summarized" } else { display };
                                expected.insert("summary".into(), serde_json::json!(display));
                            }
                        }
                        let expected = (!expected.is_empty()).then_some(Value::Object(expected));
                        assert_eq!(
                            wire.get("reasoning"),
                            expected.as_ref(),
                            "responses={responses} toggleable={toggleable} kind={kind} \
                             display={display:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn implicit_model_effort_negotiates_against_advertised_schema() {
        let capabilities = KiroRuntimeCapabilities {
            system_prompt_field_enabled: false,
            empty_response_retry_enabled: true,
            truncated_response_retry_enabled: true,
            stream_error_retry_enabled: true,
            effort_schema_path: Some(EffortSchemaPath::OutputConfig),
            effort_levels: vec![
                "low".to_string(),
                "medium".to_string(),
                "high".to_string(),
                "max".to_string(),
            ],
            default_effort_level: Some("high".to_string()),
            ..KiroRuntimeCapabilities::latest_defaults()
        };
        let implicit = adaptive_request(Some("xhigh"));
        assert_eq!(
            capabilities
                .request_effort(&implicit, Some("xhigh"))
                .expect("implicit default should negotiate")
                .as_deref(),
            Some("high")
        );
        assert!(capabilities
            .request_effort(&implicit, None)
            .expect_err("explicit unsupported effort must be rejected")
            .contains("allowed values: low, medium, high, max"));

        let supported = adaptive_request(Some("max"));
        assert_eq!(
            capabilities
                .request_effort(&supported, Some("max"))
                .expect("supported implicit preference should be preserved")
                .as_deref(),
            Some("max")
        );
    }

    #[test]
    fn transient_failure_uses_last_successful_capabilities() {
        let key = "stale-success-test".to_string();
        let capabilities = KiroRuntimeCapabilities::latest_defaults();
        CAPABILITY_CACHE.lock().expect("capability cache").insert(
            key.clone(),
            CachedCapabilities {
                directory_at: None,
                success: Some(TimedCapabilitySuccess {
                    value: capabilities.clone(),
                    resolved_at: Instant::now() - CAPABILITY_CACHE_TTL - Duration::from_secs(1),
                }),
                failure: None,
            },
        );

        let resolved = cache_capability_result(
            key.clone(),
            None,
            Err("failed to resolve AWS Bedrock model capabilities: temporary failure".to_string()),
        )
        .expect("stale success should remain usable");
        assert_eq!(resolved.system_prompt_field_enabled, capabilities.system_prompt_field_enabled);
        assert!(cached_capabilities(&key, None).is_some_and(|result| result.is_ok()));
        assert!(cached_capabilities(&key, Some(Instant::now())).is_none());
        CAPABILITY_CACHE
            .lock()
            .expect("capability cache")
            .remove(&key);
    }

    #[test]
    fn cold_failure_is_cached_without_a_false_success() {
        let key = "cold-failure-test".to_string();
        let message = "failed to resolve AWS Bedrock model capabilities: throttled".to_string();

        let result = cache_capability_result(key.clone(), None, Err(message.clone()));

        assert_eq!(result.expect_err("cold failure"), message);
        assert_eq!(
            cached_capabilities(&key, None)
                .expect("cached failure")
                .expect_err("failure"),
            message
        );
        CAPABILITY_CACHE
            .lock()
            .expect("capability cache")
            .remove(&key);
    }
}

#[cfg(test)]
mod stable_catalog_tests {
    use super::*;

    #[test]
    fn review_pool_uses_last_complete_catalog_and_live_restrictions_regardless_of_age() {
        use llm_access_core::store::kiro_review::{Policy, State};
        let now = Instant::now();
        let policy = Policy::default();
        let mut state = CatalogState::default();
        let model = |models| {
            serde_json::from_value(serde_json::json!({"models": models})).expect("catalog")
        };
        state.publish(
            now,
            &model(serde_json::json!([{"modelId":"glm-5"},{"modelId":"claude-haiku-4.5"}])),
        );
        state.reject("claude-haiku-4.5", now);
        assert_eq!(
            state
                .review_membership(now, &policy)
                .expect("fresh")
                .0
                .state,
            State::HasClaude
        );
        state.publish(now, &model(serde_json::json!([{"modelId":"glm-5"},{"modelId":"gpt-5.6-sol","consentStatus":"REQUIRED"}])));
        assert_eq!(
            state
                .review_membership(now, &policy)
                .expect("fresh")
                .0
                .models,
            ["glm-5"]
        );
        let later = now + Duration::from_secs(7 * 86400);
        let (member, evidence) = state.review_membership(later, &policy).expect("stale");
        assert_eq!(member.models, ["glm-5"]);
        assert!(evidence.refresh_due);
        state.reject("glm-5", now);
        assert!(state
            .review_membership(now, &policy)
            .expect("fresh")
            .0
            .models
            .is_empty());
        assert_eq!(
            state
                .review_membership(now + MODEL_COOLDOWN, &policy)
                .expect("cooldown elapsed")
                .0
                .models,
            ["glm-5"]
        );
        state.publish(later, &ListAvailableModelsResponse::default());
        assert_eq!(
            state
                .review_membership(later, &policy)
                .expect("transient empty")
                .0
                .models,
            ["glm-5"]
        );
        state.publish(later, &model(serde_json::json!([{"modelId":"claude-haiku-4.5"}])));
        assert_eq!(
            state
                .review_membership(later, &policy)
                .expect("new listing")
                .0
                .state,
            State::HasClaude
        );
    }

    #[test]
    fn daily_catalog_does_not_rotate_on_ordinary_traffic_or_hide_a_runtime_rejection() {
        let now = Instant::now();
        let mut state = CatalogState::default();
        let catalog = serde_json::from_value(
            serde_json::json!({"models":[{"modelId":"glm-5"},{"modelId":"other"}]}),
        )
        .expect("complete daily directory");
        state.publish(now, &catalog);
        state.daily = true;
        let later = now + Duration::from_secs(12 * 3600);
        assert_eq!(state.availability("glm-5", later), Some(true));
        assert_eq!(state.availability("claude-opus-4-8", later), Some(false));
        assert!(state
            .review_membership(later, &Default::default())
            .is_some());
        state.reject("glm-5", later);
        assert_eq!(state.availability("glm-5", later + Duration::from_secs(179)), Some(false));
        assert_eq!(state.availability("glm-5", later + super::MODEL_COOLDOWN), None);
        assert_eq!(state.availability("other", later + super::MODEL_COOLDOWN), Some(true));
        // A second model is rejected after the first expires, before
        // traffic for the first model has triggered rediscovery.
        let second = later + super::MODEL_COOLDOWN;
        state.reject("other", second);
        assert_eq!(state.availability("glm-5", second), None);
        assert_eq!(state.availability("other", second), Some(false));
        assert_eq!(state.availability("other", second + super::MODEL_COOLDOWN), None);
        assert_eq!(state.availability("claude-opus-4-8", second), Some(false));
        assert_eq!(
            state.availability("other", now + super::claude_access::rotation::INVENTORY_TTL),
            None
        );
    }

    #[test]
    fn classifier_rejection_is_isolated_and_backs_off_until_success() {
        let model = crate::provider::kiro_decision::MODEL;
        let now = Instant::now();
        let mut state = CatalogState::default();
        let catalog = serde_json::from_value(serde_json::json!({
            "models":[{"modelId":"claude-sonnet-4"}]
        }))
        .expect("catalog");
        state.publish(now, &catalog);
        assert_eq!(state.availability(model, now), None);
        assert_eq!(state.reject(model, now), Duration::from_secs(180));
        let later = now + Duration::from_secs(1);
        assert_eq!(state.reject(model, later), Duration::from_secs(179));
        assert_eq!(state.availability("claude-sonnet-4", later), Some(true));
        assert_eq!(state.availability(model, later), Some(false));
        let mut at = now + Duration::from_secs(180);
        for delay in [900, 1800, 3600, 3600] {
            assert_eq!(state.availability(model, at), None);
            assert_eq!(state.reject(model, at), Duration::from_secs(delay));
            state.publish(at, &catalog);
            state.confirm_classifier(later);
            at += Duration::from_secs(delay);
            assert_eq!(state.availability(model, at - Duration::from_millis(1)), Some(false));
        }
        state.confirm_classifier(at);
        assert_eq!(state.reject(model, at), super::MODEL_COOLDOWN);
        assert_eq!(state.reject(model, at + Duration::from_secs(7201)), super::MODEL_COOLDOWN);
    }

    #[test]
    fn model_cooldown_is_exact_and_does_not_slide_on_read() {
        let now = Instant::now();
        let mut state = CatalogState {
            snapshot: Some((
                now,
                serde_json::from_value(
                    serde_json::json!({"models":[{"modelId":"one"},{"modelId":"two"}]}),
                )
                .expect("models"),
            )),
            ..Default::default()
        };
        state.reject("one", now);
        for id in ["one", "missing"] {
            assert_eq!(state.availability(id, now + Duration::from_secs(179)), Some(false));
            assert_eq!(state.availability(id, now + Duration::from_secs(180)), None);
        }
        assert_eq!(state.availability("two", now + Duration::from_secs(181)), Some(true));
        assert_eq!(state.availability("two", now + Duration::from_secs(300)), None);
    }

    #[test]
    fn optional_metadata_lists_accept_null_missing_and_empty() {
        let catalog: ListAvailableModelsResponse = serde_json::from_value(serde_json::json!({
            "defaultModel": null,
            "models": [
                {"modelId": "null", "disclaimers": null, "refusalFallbackModels": null},
                {"modelId": "missing"},
                {"modelId": "empty", "disclaimers": [], "refusalFallbackModels": []}
            ]
        }))
        .expect("optional upstream metadata must not prevent capability discovery");
        assert_eq!(catalog.models.len(), 3);
        assert_eq!(catalog.default_model_id, None);
        for model in catalog.models {
            assert!(model.disclaimers.is_empty());
            assert!(model.refusal_fallback_models.is_empty());
            let serialized = serde_json::to_value(model).expect("serialize model");
            assert!(serialized.get("disclaimers").is_none());
            assert!(serialized.get("refusalFallbackModels").is_none());
        }
    }

    #[test]
    fn optional_metadata_lists_reject_malformed_values() {
        for field in ["disclaimers", "refusalFallbackModels"] {
            for value in [serde_json::json!({}), serde_json::json!([null])] {
                let mut model = serde_json::json!({"modelId": "malformed"});
                model[field] = value;
                assert!(serde_json::from_value::<AvailableModel>(model).is_err());
            }
        }
    }

    #[test]
    fn default_and_consent_metadata_survive_catalog_parsing() {
        let catalog: ListAvailableModelsResponse = serde_json::from_value(serde_json::json!({
            "defaultModel":{"modelId":"m"},"models":[{"modelId":"m","consentStatus":"REQUIRED","termsUrl":"https://example.com/terms","consentDescription":"Read terms","disclaimers":[{"type":"NOTICE","message":"Notice"}],"refusalFallbackModels":[{"modelId":"fallback"}]}]
        })).expect("valid fixture");
        assert_eq!(catalog.default_model_id.as_deref(), Some("m"));
        let public = catalog.models[0].public_entry("m", None, true);
        assert_eq!(public["consent_status"], "REQUIRED");
        assert_eq!(public["refusal_fallback_models"][0]["modelId"], "fallback");
    }
}
