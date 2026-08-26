//! Kiro credential refresh helpers for the standalone provider runtime.

use std::{
    collections::HashMap,
    hash::{DefaultHasher, Hash, Hasher},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, LazyLock, Mutex,
    },
    time::{Duration as StdDuration, Instant},
};

use anyhow::{anyhow, bail, Context};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use chrono::{DateTime, Duration, Utc};
use llm_access_core::store::{
    ProviderKiroAuthUpdate, ProviderKiroRoute, ProviderProxyConfig, ProviderRouteStore,
    KEY_STATUS_ACTIVE, KEY_STATUS_DISABLED,
};
use llm_access_kiro::{
    auth_file::{
        KiroAuthRecord, DEFAULT_KIRO_VERSION, DEFAULT_NODE_VERSION, DEFAULT_SYSTEM_VERSION,
    },
    machine_id,
    wire::{
        IdcRefreshRequest, IdcRefreshResponse, RefreshRequest, RefreshResponse, UsageLimitsResponse,
    },
};
use serde_json::Value;

use crate::kiro_headers;

const REFRESH_EARLY_MINUTES: i64 = 10;
const KIRO_USAGE_AWS_SDK_VERSION: &str = "1.0.0";
const KIRO_PROFILES_AWS_SDK_VERSION: &str = "1.0.0";
const KIRO_IDC_AWS_SDK_VERSION: &str = "3.980.0";
const KIRO_IDC_AMZ_SDK_REQUEST: &str = "attempt=1; max=4";
const KIRO_UPSTREAM_BASE_URL_ENV: &str = "KIRO_UPSTREAM_BASE_URL";
const KIRO_RUNTIME_UPSTREAM_BASE_URL_ENV: &str = "KIRO_RUNTIME_UPSTREAM_BASE_URL";
const KIRO_MANAGEMENT_UPSTREAM_BASE_URL_ENV: &str = "KIRO_MANAGEMENT_UPSTREAM_BASE_URL";
#[cfg(test)]
const KIRO_AUTH_UPSTREAM_BASE_URL_ENV: &str = "KIRO_AUTH_UPSTREAM_BASE_URL";
const DEFAULT_TRANSIENT_REFRESH_COOLDOWN: StdDuration = StdDuration::from_secs(30);
const MAX_TRANSIENT_REFRESH_COOLDOWN: StdDuration = StdDuration::from_secs(5 * 60);
const KIRO_SOCIAL_SIGN_IN_PROFILE_ARN: &str =
    "arn:aws:codewhisperer:us-east-1:699475941385:profile/EHGA3GRVQMUK";
const KIRO_BUILDER_ID_PROFILE_ARN: &str =
    "arn:aws:codewhisperer:us-east-1:638616132270:profile/AAAACCCCXXXX";
const KIRO_STANDARD_PROFILE_REGIONS: &[&str] = &[
    "us-east-1",
    "eu-central-1",
    "us-gov-east-1",
    "us-gov-west-1",
    "us-iso-east-1",
    "us-isob-east-1",
    "us-isof-south-1",
    "us-isof-east-1",
];

static REFRESH_LOCKS: LazyLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static REFRESH_COORDINATOR: LazyLock<RefreshCoordinator> = LazyLock::new(RefreshCoordinator::new);

struct RefreshCoordinator {
    global_limit: Arc<DynamicRefreshLimiter>,
    proxy_limits: Mutex<HashMap<u64, Arc<DynamicRefreshLimiter>>>,
    per_proxy_max: AtomicUsize,
    cooldowns: Mutex<HashMap<String, RefreshCooldown>>,
}

struct DynamicRefreshLimiter {
    state: Mutex<DynamicRefreshLimiterState>,
    notify: tokio::sync::Notify,
}

struct DynamicRefreshLimiterState {
    active: usize,
    max: usize,
}

impl DynamicRefreshLimiter {
    fn new(max: usize) -> Self {
        Self {
            state: Mutex::new(DynamicRefreshLimiterState {
                active: 0,
                max,
            }),
            notify: tokio::sync::Notify::new(),
        }
    }

    fn set_max(&self, max: usize) -> anyhow::Result<bool> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| anyhow!("AWS Bedrock authentication refresh limiter poisoned"))?;
        if state.max == max {
            return Ok(false);
        }
        state.max = max;
        drop(state);
        self.notify.notify_waiters();
        Ok(true)
    }

    async fn acquire(self: &Arc<Self>) -> anyhow::Result<DynamicRefreshPermit> {
        loop {
            // Register before checking state so a release between the check and
            // await cannot strand this waiter.
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self
                    .state
                    .lock()
                    .map_err(|_| anyhow!("AWS Bedrock authentication refresh limiter poisoned"))?;
                if state.active < state.max {
                    state.active += 1;
                    return Ok(DynamicRefreshPermit {
                        limiter: Arc::clone(self),
                    });
                }
            }
            notified.await;
        }
    }
}

struct DynamicRefreshPermit {
    limiter: Arc<DynamicRefreshLimiter>,
}

impl Drop for DynamicRefreshPermit {
    fn drop(&mut self) {
        let mut state = self
            .limiter
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.active = state.active.saturating_sub(1);
        drop(state);
        self.limiter.notify.notify_one();
    }
}

#[derive(Clone)]
struct RefreshCooldown {
    until: Instant,
    reason: String,
}

impl RefreshCoordinator {
    fn new() -> Self {
        Self::with_limits(
            llm_access_core::store::DEFAULT_KIRO_AUTH_REFRESH_MAX_CONCURRENCY as usize,
            llm_access_core::store::DEFAULT_KIRO_AUTH_REFRESH_PER_PROXY_MAX_CONCURRENCY as usize,
        )
    }

    fn with_limits(global_limit: usize, per_proxy_limit: usize) -> Self {
        Self {
            global_limit: Arc::new(DynamicRefreshLimiter::new(global_limit)),
            proxy_limits: Mutex::new(HashMap::new()),
            per_proxy_max: AtomicUsize::new(per_proxy_limit),
            cooldowns: Mutex::new(HashMap::new()),
        }
    }

    fn configure(&self, global_limit: usize, per_proxy_limit: usize) -> anyhow::Result<()> {
        let global_limit = global_limit.clamp(1, 256);
        let per_proxy_limit = per_proxy_limit.clamp(1, 256);
        let global_changed = self.global_limit.set_max(global_limit)?;
        let previous_per_proxy = self.per_proxy_max.swap(per_proxy_limit, Ordering::AcqRel);
        let per_proxy_changed = previous_per_proxy != per_proxy_limit;
        if per_proxy_changed {
            for limiter in self
                .proxy_limits
                .lock()
                .map_err(|_| {
                    anyhow!("AWS Bedrock authentication refresh proxy limiter registry poisoned")
                })?
                .values()
            {
                let _ = limiter.set_max(per_proxy_limit)?;
            }
        }
        if !global_changed && !per_proxy_changed {
            return Ok(());
        }
        tracing::info!(
            global_limit,
            per_proxy_limit,
            "updated AWS Bedrock authentication refresh concurrency"
        );
        Ok(())
    }

    async fn acquire(&self, route: &ProviderKiroRoute) -> anyhow::Result<RefreshPermits> {
        // Take the egress permit first so waiters for one busy proxy do not
        // consume the small global refresh budget needed by other proxies.
        let proxy_limit = {
            let key = refresh_egress_key(route.proxy.as_ref());
            let per_proxy_max = self.per_proxy_max.load(Ordering::Acquire);
            self.proxy_limits
                .lock()
                .map_err(|_| {
                    anyhow!("AWS Bedrock authentication refresh proxy limiter registry poisoned")
                })?
                .entry(key)
                .or_insert_with(|| Arc::new(DynamicRefreshLimiter::new(per_proxy_max)))
                .clone()
        };
        let proxy = proxy_limit.acquire().await?;
        let global = self.global_limit.acquire().await?;
        Ok(RefreshPermits {
            _proxy: proxy,
            _global: global,
        })
    }

    fn cooldown_remaining(&self, account_name: &str) -> anyhow::Result<Option<RefreshCooldown>> {
        let mut cooldowns = self.cooldowns.lock().map_err(|_| {
            anyhow!("AWS Bedrock authentication refresh cooldown registry poisoned")
        })?;
        let Some(cooldown) = cooldowns.get(account_name).cloned() else {
            return Ok(None);
        };
        if cooldown.until > Instant::now() {
            return Ok(Some(cooldown));
        }
        cooldowns.remove(account_name);
        Ok(None)
    }

    fn mark_cooldown(
        &self,
        account_name: &str,
        retry_after: Option<StdDuration>,
        reason: &str,
    ) -> anyhow::Result<()> {
        let delay = retry_after
            .unwrap_or(DEFAULT_TRANSIENT_REFRESH_COOLDOWN)
            .min(MAX_TRANSIENT_REFRESH_COOLDOWN);
        self.cooldowns
            .lock()
            .map_err(|_| anyhow!("AWS Bedrock authentication refresh cooldown registry poisoned"))?
            .insert(account_name.to_string(), RefreshCooldown {
                until: Instant::now() + delay,
                reason: reason.to_string(),
            });
        Ok(())
    }

    fn clear_cooldown(&self, account_name: &str) -> anyhow::Result<()> {
        self.cooldowns
            .lock()
            .map_err(|_| anyhow!("AWS Bedrock authentication refresh cooldown registry poisoned"))?
            .remove(account_name);
        Ok(())
    }
}

pub(crate) fn configure_refresh_concurrency(global_limit: u64, per_proxy_limit: u64) {
    if let Err(error) = REFRESH_COORDINATOR.configure(
        usize::try_from(global_limit).unwrap_or(usize::MAX),
        usize::try_from(per_proxy_limit).unwrap_or(usize::MAX),
    ) {
        tracing::warn!(%error, "failed to update AWS Bedrock authentication refresh concurrency");
    }
}

struct RefreshPermits {
    _proxy: DynamicRefreshPermit,
    _global: DynamicRefreshPermit,
}

fn refresh_egress_key(proxy: Option<&ProviderProxyConfig>) -> u64 {
    let mut hasher = DefaultHasher::new();
    match proxy {
        Some(proxy) => {
            proxy.proxy_url.hash(&mut hasher);
            proxy.proxy_username.hash(&mut hasher);
        },
        None => "direct".hash(&mut hasher),
    }
    hasher.finish()
}

pub(crate) fn refresh_egress_diagnostic(route: &ProviderKiroRoute) -> String {
    match route.proxy.as_ref() {
        Some(proxy) => format!("proxy:{:016x}", refresh_egress_key(Some(proxy))),
        None => "direct".to_string(),
    }
}

/// Permanent credential failure returned by the OAuth/OIDC refresh APIs.
#[derive(Debug)]
struct TerminalRefreshAuthError {
    message: String,
}

impl std::fmt::Display for TerminalRefreshAuthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for TerminalRefreshAuthError {}

/// A temporary authentication refresh failure that must not fan out into a
/// refresh storm. The retry hint is shared by all callers for the account.
#[derive(Debug)]
struct TransientRefreshError {
    message: String,
    retry_after: Option<StdDuration>,
}

impl std::fmt::Display for TransientRefreshError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for TransientRefreshError {}

pub(crate) fn transient_refresh_retry_after(error: &anyhow::Error) -> Option<StdDuration> {
    error
        .downcast_ref::<TransientRefreshError>()
        .and_then(|error| error.retry_after)
}

#[derive(Debug, Clone)]
pub(crate) struct KiroCallContext {
    pub auth: KiroAuthRecord,
    pub access_token: String,
}

pub(crate) async fn ensure_context_for_route(
    route: &ProviderKiroRoute,
    store: &dyn ProviderRouteStore,
    force_refresh: bool,
) -> anyhow::Result<KiroCallContext> {
    ensure_context_for_route_with_profile_requirement(
        route,
        store,
        force_refresh,
        ProfileArnRequirement::Optional,
    )
    .await
}

pub(crate) async fn ensure_context_for_route_requiring_profile(
    route: &ProviderKiroRoute,
    store: &dyn ProviderRouteStore,
    force_refresh: bool,
) -> anyhow::Result<KiroCallContext> {
    ensure_context_for_route_with_profile_requirement(
        route,
        store,
        force_refresh,
        ProfileArnRequirement::Required,
    )
    .await
}

async fn ensure_context_for_route_with_profile_requirement(
    route: &ProviderKiroRoute,
    store: &dyn ProviderRouteStore,
    force_refresh: bool,
    profile_requirement: ProfileArnRequirement,
) -> anyhow::Result<KiroCallContext> {
    let auth = parse_route_auth(route)?;
    if !force_refresh
        && !needs_refresh(&auth)
        && !profile_resolution_needed(&auth, profile_requirement)
    {
        let access_token = non_empty_access_token(&auth)?;
        return Ok(KiroCallContext {
            auth,
            access_token,
        });
    }

    let refresh_lock = refresh_lock_for_account(&route.account_name)?;
    let _guard = refresh_lock.lock().await;
    let refresh_was_required = force_refresh || needs_refresh(&auth);
    if refresh_was_required {
        if let Some(cache) = llm_access_store::local_dispatch_cache::LocalDispatchCache::live() {
            if let Ok(Some(row)) = cache
                .reload_account_auth(llm_access_core::store::PROVIDER_KIRO, &route.account_name)
                .await
            {
                cache.apply_token_update(llm_access_store::local_dispatch_cache::TokenApply {
                    provider: llm_access_core::store::PROVIDER_KIRO,
                    account_name: row.account_name,
                    auth_json: row.auth_json,
                    updated_at_ms: row.updated_at_ms,
                    status: row.status,
                    last_error: row.last_error,
                    last_refresh_at_ms: row.last_refresh_at_ms,
                    profile_arn: row.profile_arn,
                    user_id: row.user_id,
                    account_id: row.account_id,
                });
            }
        }
    }
    let latest_route = match store
        .resolve_kiro_account_route(&route.account_name)
        .await
        .context("reload AWS Bedrock account before authentication refresh")?
    {
        Some(latest) => latest,
        None if !refresh_was_required => route.clone(),
        None => bail!("AWS Bedrock account is no longer available"),
    };
    let latest = parse_route_auth(&latest_route)?;
    if force_refresh && auth_material_changed(&auth, &latest) && !access_token_is_expired(&latest) {
        let (resolved, changed) =
            resolve_profile_arn_for_auth(&latest_route, &latest, profile_requirement).await?;
        if changed {
            persist_active_kiro_auth_update(&latest_route, store, &resolved).await?;
        }
        let access_token = non_empty_access_token(&resolved)?;
        return Ok(KiroCallContext {
            auth: resolved,
            access_token,
        });
    }
    if !force_refresh && !needs_refresh(&latest) {
        let (resolved, changed) =
            resolve_profile_arn_for_auth(&latest_route, &latest, profile_requirement).await?;
        if changed {
            persist_active_kiro_auth_update(&latest_route, store, &resolved).await?;
        }
        let access_token = non_empty_access_token(&resolved)?;
        return Ok(KiroCallContext {
            auth: resolved,
            access_token,
        });
    }

    if let Some(cooldown) = REFRESH_COORDINATOR.cooldown_remaining(&route.account_name)? {
        if !access_token_is_expired(&latest) {
            tracing::warn!(
                account = %route.account_name,
                reason = %cooldown.reason,
                "using an unexpired AWS Bedrock access token while authentication refresh is cooling down"
            );
            return context_from_unexpired_auth(&latest_route, store, &latest, profile_requirement)
                .await;
        }
        return Err(TransientRefreshError {
            message: cooldown.reason,
            retry_after: Some(cooldown.until.saturating_duration_since(Instant::now())),
        }
        .into());
    }

    let refreshed = match refresh_auth(&latest_route, &latest).await {
        Ok(refreshed) => {
            REFRESH_COORDINATOR.clear_cooldown(&route.account_name)?;
            refreshed
        },
        Err(err) => {
            if let Some(auth_failure) = err.downcast_ref::<TerminalRefreshAuthError>() {
                store
                    .save_kiro_auth_update(terminal_refresh_auth_update(
                        &latest_route,
                        &latest,
                        auth_failure,
                    )?)
                    .await?;
                return Err(err);
            }
            if let Some(transient) = err.downcast_ref::<TransientRefreshError>() {
                REFRESH_COORDINATOR.mark_cooldown(
                    &route.account_name,
                    transient.retry_after,
                    &transient.message,
                )?;
            }
            if !access_token_is_expired(&latest) {
                tracing::warn!(
                    account = %route.account_name,
                    error = %err,
                    "using an unexpired AWS Bedrock access token after proactive authentication refresh failed"
                );
                return context_from_unexpired_auth(
                    &latest_route,
                    store,
                    &latest,
                    profile_requirement,
                )
                .await;
            }
            return Err(err);
        },
    };
    let (refreshed, _changed) =
        resolve_profile_arn_for_auth(&latest_route, &refreshed, profile_requirement).await?;
    let access_token = non_empty_access_token(&refreshed)?;
    persist_active_kiro_auth_update(&latest_route, store, &refreshed).await?;
    Ok(KiroCallContext {
        auth: refreshed,
        access_token,
    })
}

async fn context_from_unexpired_auth(
    route: &ProviderKiroRoute,
    store: &dyn ProviderRouteStore,
    auth: &KiroAuthRecord,
    profile_requirement: ProfileArnRequirement,
) -> anyhow::Result<KiroCallContext> {
    let (resolved, changed) =
        resolve_profile_arn_for_auth(route, auth, profile_requirement).await?;
    if changed {
        persist_active_kiro_auth_update(route, store, &resolved).await?;
    }
    let access_token = non_empty_access_token(&resolved)?;
    Ok(KiroCallContext {
        auth: resolved,
        access_token,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProfileArnRequirement {
    Optional,
    Required,
}

fn terminal_refresh_auth_update(
    route: &ProviderKiroRoute,
    auth: &KiroAuthRecord,
    error: &TerminalRefreshAuthError,
) -> anyhow::Result<ProviderKiroAuthUpdate> {
    let mut disabled = auth.clone();
    disabled.disabled = true;
    disabled.disabled_reason = Some("invalid_refresh_token".to_string());
    Ok(ProviderKiroAuthUpdate {
        account_name: route.account_name.clone(),
        auth_json: refreshed_auth_json(&route.auth_json, &disabled)
            .context("serialize disabled auth")?,
        auth_method: disabled.auth_method().to_string(),
        account_id: account_id_from_auth_json(&route.auth_json),
        profile_arn: disabled.profile_arn.clone(),
        user_id: user_id_from_auth_json(&route.auth_json),
        status: KEY_STATUS_DISABLED.to_string(),
        last_error: Some(error.to_string()),
        refreshed_at_ms: now_ms(),
    })
}

fn profile_resolution_needed(auth: &KiroAuthRecord, requirement: ProfileArnRequirement) -> bool {
    current_profile_arn(auth).is_none()
        && (matches!(requirement, ProfileArnRequirement::Required) || supports_profiles(auth))
}

fn current_profile_arn(auth: &KiroAuthRecord) -> Option<&str> {
    auth.profile_arn
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

async fn resolve_profile_arn_for_auth(
    route: &ProviderKiroRoute,
    auth: &KiroAuthRecord,
    requirement: ProfileArnRequirement,
) -> anyhow::Result<(KiroAuthRecord, bool)> {
    if current_profile_arn(auth).is_some() {
        return Ok((auth.clone(), false));
    }
    if !supports_profiles(auth) {
        if matches!(requirement, ProfileArnRequirement::Required) {
            bail!("profileArn is required but could not be resolved");
        }
        return Ok((auth.clone(), false));
    }

    if let Some(profile_arn) = fixed_profile_arn(auth) {
        let mut resolved = auth.clone();
        resolved.profile_arn = Some(profile_arn.to_string());
        return Ok((resolved, true));
    }

    let fetched = match fetch_profile_arn_from_backend(route, auth).await {
        Ok(profile_arn) => profile_arn,
        Err(err) => {
            if matches!(requirement, ProfileArnRequirement::Optional) {
                return Ok((auth.clone(), false));
            }
            return Err(err.context("profileArn is required but could not be resolved"));
        },
    };

    let Some(profile_arn) = fetched else {
        if matches!(requirement, ProfileArnRequirement::Required) {
            bail!("profileArn is required but could not be resolved");
        }
        return Ok((auth.clone(), false));
    };

    let mut resolved = auth.clone();
    resolved.profile_arn = Some(profile_arn);
    Ok((resolved, true))
}

fn supports_profiles(auth: &KiroAuthRecord) -> bool {
    let provider = normalized_token_provider(auth);
    let is_idc_provider =
        matches!(provider.as_deref(), Some("Enterprise" | "Internal" | "BuilderId"));
    let is_external_idp =
        auth.auth_method() == "external_idp" || matches!(provider.as_deref(), Some("ExternalIdp"));
    let is_social = auth.auth_method() == "social";
    is_idc_provider || is_external_idp || is_social
}

fn fixed_profile_arn(auth: &KiroAuthRecord) -> Option<&'static str> {
    match normalized_token_provider(auth).as_deref() {
        Some("BuilderId") => Some(KIRO_BUILDER_ID_PROFILE_ARN),
        Some("Github" | "Google") => Some(KIRO_SOCIAL_SIGN_IN_PROFILE_ARN),
        _ => None,
    }
}

fn normalized_token_provider(auth: &KiroAuthRecord) -> Option<String> {
    let provider = auth
        .provider
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())?;
    let normalized = if provider.eq_ignore_ascii_case("github") {
        "Github"
    } else if provider.eq_ignore_ascii_case("google") {
        "Google"
    } else if provider.eq_ignore_ascii_case("builderid")
        || provider.eq_ignore_ascii_case("builder-id")
        || provider.eq_ignore_ascii_case("aws")
    {
        "BuilderId"
    } else if provider.eq_ignore_ascii_case("enterprise") {
        "Enterprise"
    } else if provider.eq_ignore_ascii_case("internal") {
        "Internal"
    } else if provider.eq_ignore_ascii_case("externalidp")
        || provider.eq_ignore_ascii_case("external_idp")
    {
        "ExternalIdp"
    } else {
        provider
    };
    Some(normalized.to_string())
}

async fn fetch_profile_arn_from_backend(
    route: &ProviderKiroRoute,
    auth: &KiroAuthRecord,
) -> anyhow::Result<Option<String>> {
    let client = provider_client(route.proxy.as_ref())?;
    let access_token = non_empty_access_token(auth)?;
    let mut profiles = Vec::new();
    for region in profile_regions_to_query(auth) {
        let region_profiles =
            match fetch_profile_candidates_for_region(&client, auth, &access_token, region).await {
                Ok(region_profiles) => region_profiles,
                Err(_) => continue,
            };
        profiles.extend(region_profiles);
    }
    Ok(profiles
        .into_iter()
        .filter_map(|profile| profile.arn.map(|arn| arn.trim().to_string()))
        .find(|arn| !arn.is_empty()))
}

async fn fetch_profile_candidates_for_region(
    client: &reqwest::Client,
    auth: &KiroAuthRecord,
    access_token: &str,
    region: &str,
) -> anyhow::Result<Vec<ListAvailableProfile>> {
    let upstream_base = codewhisperer_profiles_base_url(region)?;
    let upstream_url = format!("{upstream_base}/ListAvailableProfiles");
    let host = upstream_host_header(&upstream_url)?;
    let mut next_token: Option<String> = None;
    let mut profiles = Vec::new();
    loop {
        let request_body = serde_json::to_vec(&ListAvailableProfilesRequest {
            next_token: next_token.clone(),
        })
        .context("encode ListAvailableProfiles request")?;
        let response = kiro_headers::add_kiro_headers(
            client.post(&upstream_url),
            auth,
            kiro_headers::KiroHeaderConfig {
                upstream_host: &host,
                access_token,
                service: kiro_headers::KiroAwsService::CodeWhispererRuntime,
                client_version: KIRO_PROFILES_AWS_SDK_VERSION,
                sdk_request: "attempt=1; max=1",
                content_type: Some("application/json"),
                accept: Some("application/json"),
                connection_close: true,
                agent_mode: None,
                include_opt_out: false,
            },
        )?
        .body(request_body)
        .send()
        .await
        .with_context(|| format!("request kiro ListAvailableProfiles for region {region}"))?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            bail!("kiro ListAvailableProfiles failed for {region}: {status} {body}");
        }
        let payload: ListAvailableProfilesResponse = response
            .json()
            .await
            .with_context(|| format!("parse kiro ListAvailableProfiles response for {region}"))?;
        profiles.extend(payload.profiles);
        if let Some(token) = payload
            .next_token
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            next_token = Some(token.to_string());
            continue;
        }
        return Ok(profiles);
    }
}

fn profile_regions_to_query(auth: &KiroAuthRecord) -> Vec<&'static str> {
    if auth.auth_method() == "external_idp" {
        return KIRO_STANDARD_PROFILE_REGIONS.to_vec();
    }
    let idc_region = auth.effective_auth_region();
    let idc_partition = aws_partition_for_region(idc_region);
    let filtered: Vec<&'static str> = KIRO_STANDARD_PROFILE_REGIONS
        .iter()
        .copied()
        .filter(|region| aws_partition_for_region(region) == idc_partition)
        .collect();
    if filtered.is_empty() {
        vec!["us-east-1", "eu-central-1"]
    } else {
        filtered
    }
}

fn aws_partition_for_region(region: &str) -> &'static str {
    if region.starts_with("cn-") {
        "aws-cn"
    } else if region.starts_with("us-gov-") {
        "aws-us-gov"
    } else if region.starts_with("us-isof-") {
        "aws-iso-f"
    } else if region.starts_with("us-isob-") {
        "aws-iso-b"
    } else if region.starts_with("us-iso-") {
        "aws-iso"
    } else {
        "aws"
    }
}

fn codewhisperer_profiles_base_url(region: &str) -> anyhow::Result<String> {
    if let Some(overridden) = read_upstream_env(KIRO_UPSTREAM_BASE_URL_ENV) {
        return Ok(overridden);
    }
    let url = match region {
        "us-east-1" => "https://q.us-east-1.amazonaws.com",
        "eu-central-1" => "https://q.eu-central-1.amazonaws.com",
        "us-gov-east-1" => "https://q-fips.us-gov-east-1.amazonaws.com",
        "us-gov-west-1" => "https://q-fips.us-gov-west-1.amazonaws.com",
        "us-iso-east-1" => "https://q.us-iso-east-1.c2s.ic.gov",
        "us-isob-east-1" => "https://q.us-isob-east-1.sc2s.sgov.gov",
        "us-isof-south-1" => "https://q.us-isof-south-1.csp.hci.ic.gov",
        "us-isof-east-1" => "https://q.us-isof-east-1.csp.hci.ic.gov",
        _ => bail!("unsupported CodeWhisperer profile region: {region}"),
    };
    Ok(url.to_string())
}

async fn persist_active_kiro_auth_update(
    route: &ProviderKiroRoute,
    store: &dyn ProviderRouteStore,
    auth: &KiroAuthRecord,
) -> anyhow::Result<()> {
    store
        .save_kiro_auth_update(ProviderKiroAuthUpdate {
            account_name: route.account_name.clone(),
            auth_json: refreshed_auth_json(&route.auth_json, auth)
                .context("serialize refreshed kiro auth")?,
            auth_method: auth.auth_method().to_string(),
            account_id: account_id_from_auth_json(&route.auth_json),
            profile_arn: auth.profile_arn.clone(),
            user_id: user_id_from_auth_json(&route.auth_json),
            status: KEY_STATUS_ACTIVE.to_string(),
            last_error: None,
            refreshed_at_ms: now_ms(),
        })
        .await
}

#[derive(Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct ListAvailableProfilesRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    next_token: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListAvailableProfilesResponse {
    #[serde(default)]
    profiles: Vec<ListAvailableProfile>,
    #[serde(default)]
    next_token: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListAvailableProfile {
    #[serde(default)]
    arn: Option<String>,
}

pub(crate) async fn fetch_usage_limits_for_route(
    route: &ProviderKiroRoute,
    store: &dyn ProviderRouteStore,
    force_refresh: bool,
) -> anyhow::Result<UsageLimitsResponse> {
    let ctx = ensure_context_for_route_requiring_profile(route, store, force_refresh).await?;
    let region = ctx.auth.effective_api_region().to_string();
    let upstream_base = management_upstream_base_url(&region);
    let mut url =
        format!("{upstream_base}/getUsageLimits?origin=AI_EDITOR&resourceType=AGENTIC_REQUEST");
    if let Some(profile_arn) = ctx
        .auth
        .profile_arn
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        let encoded =
            url::form_urlencoded::byte_serialize(profile_arn.as_bytes()).collect::<String>();
        url.push_str("&profileArn=");
        url.push_str(&encoded);
    }
    let client = provider_client(route.proxy.as_ref())?;
    let host = upstream_host_header(&url)?;
    let response = kiro_headers::add_kiro_headers(
        client.get(url),
        &ctx.auth,
        kiro_headers::KiroHeaderConfig {
            upstream_host: &host,
            access_token: &ctx.access_token,
            service: kiro_headers::KiroAwsService::CodeWhispererRuntime,
            client_version: KIRO_USAGE_AWS_SDK_VERSION,
            sdk_request: "attempt=1; max=1",
            content_type: None,
            accept: None,
            connection_close: true,
            agent_mode: None,
            include_opt_out: false,
        },
    )?
    .send()
    .await
    .context("request kiro usage limits")?;
    if !response.status().is_success() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        bail!("kiro usage limit request failed: {status} {body}");
    }
    response.json().await.context("parse kiro usage limits")
}

pub(crate) fn runtime_upstream_base_url(region: &str) -> String {
    configured_upstream_base_url(
        KIRO_RUNTIME_UPSTREAM_BASE_URL_ENV,
        format!("https://runtime.{region}.kiro.dev"),
    )
}

pub(crate) fn management_upstream_base_url(region: &str) -> String {
    configured_upstream_base_url(
        KIRO_MANAGEMENT_UPSTREAM_BASE_URL_ENV,
        format!("https://management.{region}.kiro.dev"),
    )
}

pub(crate) fn upstream_host_header(upstream_url: &str) -> anyhow::Result<String> {
    let parsed = reqwest::Url::parse(upstream_url)
        .with_context(|| format!("parse kiro upstream url: {upstream_url}"))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| anyhow!("kiro upstream url missing host: {upstream_url}"))?;
    Ok(match parsed.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_string(),
    })
}

fn configured_upstream_base_url(split_env_var: &str, default: String) -> String {
    read_upstream_env(split_env_var)
        .or_else(|| read_upstream_env(KIRO_UPSTREAM_BASE_URL_ENV))
        .unwrap_or(default)
}

fn auth_upstream_base_url(region: &str) -> String {
    #[cfg(test)]
    if let Some(overridden) = read_upstream_env(KIRO_AUTH_UPSTREAM_BASE_URL_ENV) {
        return overridden;
    }
    format!("https://prod.{region}.auth.desktop.kiro.dev")
}

fn read_upstream_env(env_var: &str) -> Option<String> {
    std::env::var(env_var)
        .ok()
        .map(|value| value.trim().trim_end_matches('/').to_string())
        .filter(|value| !value.is_empty())
}

fn refreshed_auth_json(original_json: &str, refreshed: &KiroAuthRecord) -> anyhow::Result<String> {
    let mut original = serde_json::from_str::<Value>(original_json)
        .unwrap_or_else(|_| Value::Object(serde_json::Map::new()));
    let refreshed = serde_json::to_value(refreshed)?;
    let Some(original_object) = original.as_object_mut() else {
        return serde_json::to_string(&refreshed).context("serialize refreshed kiro auth object");
    };
    if let Some(refreshed_object) = refreshed.as_object() {
        for (key, value) in refreshed_object {
            original_object.insert(key.clone(), value.clone());
        }
    }
    serde_json::to_string(&original).context("serialize merged refreshed kiro auth object")
}

fn parse_route_auth(route: &ProviderKiroRoute) -> anyhow::Result<KiroAuthRecord> {
    let mut value: Value =
        serde_json::from_str(&route.auth_json).context("parse kiro auth json")?;
    if let Some(object) = value.as_object_mut() {
        object
            .entry("name".to_string())
            .or_insert_with(|| Value::String(route.account_name.clone()));
    }
    let mut auth: KiroAuthRecord =
        serde_json::from_value(value).context("parse kiro auth record")?;
    if auth.name.trim().is_empty() {
        auth.name = route.account_name.clone();
    }
    if auth.profile_arn.is_none() {
        auth.profile_arn = route.profile_arn.clone();
    }
    if auth.api_region.is_none() {
        auth.api_region = Some(route.api_region.clone());
    }
    Ok(auth.canonicalize())
}

fn non_empty_access_token(auth: &KiroAuthRecord) -> anyhow::Result<String> {
    auth.access_token
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
        .ok_or_else(|| anyhow!("kiro access token missing"))
}

fn needs_refresh(auth: &KiroAuthRecord) -> bool {
    let Some(access_token) = auth.access_token.as_deref().map(str::trim) else {
        return true;
    };
    if access_token.is_empty() {
        return true;
    }
    let expires_at = auth
        .expires_at
        .as_deref()
        .and_then(parse_rfc3339_utc)
        .or_else(|| access_token_expiry(access_token));
    let Some(expires_at) = expires_at else {
        return false;
    };
    expires_at <= Utc::now() + Duration::minutes(REFRESH_EARLY_MINUTES)
}

fn access_token_is_expired(auth: &KiroAuthRecord) -> bool {
    let Some(access_token) = auth.access_token.as_deref().map(str::trim) else {
        return true;
    };
    if access_token.is_empty() {
        return true;
    }
    auth.expires_at
        .as_deref()
        .and_then(parse_rfc3339_utc)
        .or_else(|| access_token_expiry(access_token))
        .is_some_and(|expires_at| expires_at <= Utc::now())
}

fn auth_material_changed(initial: &KiroAuthRecord, latest: &KiroAuthRecord) -> bool {
    initial.access_token != latest.access_token
        || initial.refresh_token != latest.refresh_token
        || initial.expires_at != latest.expires_at
}

async fn refresh_auth(
    route: &ProviderKiroRoute,
    auth: &KiroAuthRecord,
) -> anyhow::Result<KiroAuthRecord> {
    validate_refresh_token(auth)?;
    let _permits = REFRESH_COORDINATOR.acquire(route).await?;
    let method = auth.auth_method();
    if matches!(method, "idc" | "builder-id" | "iam") {
        refresh_idc(route, auth).await
    } else {
        refresh_social(route, auth).await
    }
}

fn validate_refresh_token(auth: &KiroAuthRecord) -> anyhow::Result<()> {
    let refresh_token = auth
        .refresh_token
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| anyhow!("missing refresh token"))?;
    if refresh_token.len() < 100 || refresh_token.ends_with("...") || refresh_token.contains("...")
    {
        bail!("refresh token appears truncated");
    }
    Ok(())
}

async fn refresh_social(
    route: &ProviderKiroRoute,
    auth: &KiroAuthRecord,
) -> anyhow::Result<KiroAuthRecord> {
    let refresh_token = auth
        .refresh_token
        .clone()
        .ok_or_else(|| anyhow!("missing refresh token"))?;
    let region = auth.effective_auth_region();
    let auth_base = auth_upstream_base_url(region);
    let url = format!("{auth_base}/refreshToken");
    let host = upstream_host_header(&url)?;
    let client = provider_client(route.proxy.as_ref())?;
    let machine_id = machine_id::generate_from_auth(auth)
        .ok_or_else(|| anyhow!("failed to derive machine id"))?;
    let response = client
        .post(url)
        .header("accept", "application/json, text/plain, */*")
        .header("content-type", "application/json")
        .header("user-agent", social_refresh_user_agent(&machine_id))
        .header("accept-encoding", "gzip, compress, deflate, br")
        .header("host", host)
        .header("connection", "close")
        .json(&RefreshRequest {
            refresh_token,
        })
        .send()
        .await
        .map_err(|source| TransientRefreshError {
            message: format!("AWS Bedrock authentication refresh request failed: {source}"),
            retry_after: Some(DEFAULT_TRANSIENT_REFRESH_COOLDOWN),
        })?;
    if !response.status().is_success() {
        let status = response.status();
        let retry_after = crate::provider::retry_after_header_duration(response.headers());
        let body = response.text().await.unwrap_or_default();
        if is_terminal_refresh_auth_failure(status.as_u16(), &body) {
            return Err(TerminalRefreshAuthError {
                message: format!("authentication credentials rejected: {status} {body}"),
            }
            .into());
        }
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
            return Err(TransientRefreshError {
                message: format!(
                    "AWS Bedrock authentication refresh temporarily failed: {status} {body}"
                ),
                retry_after: retry_after.or(Some(DEFAULT_TRANSIENT_REFRESH_COOLDOWN)),
            }
            .into());
        }
        bail!("AWS Bedrock authentication refresh failed: {status} {body}");
    }
    let payload: RefreshResponse = response.json().await.context("parse refresh response")?;
    let mut next_auth = auth.clone();
    next_auth.access_token = Some(payload.access_token);
    if let Some(refresh_token) = payload.refresh_token {
        next_auth.refresh_token = Some(refresh_token);
    }
    if let Some(profile_arn) = payload.profile_arn {
        next_auth.profile_arn = Some(profile_arn);
    }
    next_auth.expires_at =
        derive_refreshed_expires_at(next_auth.access_token.as_deref(), payload.expires_in);
    Ok(next_auth)
}

async fn refresh_idc(
    route: &ProviderKiroRoute,
    auth: &KiroAuthRecord,
) -> anyhow::Result<KiroAuthRecord> {
    let refresh_token = auth
        .refresh_token
        .clone()
        .ok_or_else(|| anyhow!("missing refresh token"))?;
    let client_id = auth
        .client_id
        .clone()
        .ok_or_else(|| anyhow!("missing clientId"))?;
    let client_secret = auth
        .client_secret
        .clone()
        .ok_or_else(|| anyhow!("missing clientSecret"))?;
    let region = auth.effective_auth_region();
    let client = provider_client(route.proxy.as_ref())?;
    let response = client
        .post(format!("https://oidc.{region}.amazonaws.com/token"))
        .header("content-type", "application/json")
        .header("host", format!("oidc.{region}.amazonaws.com"))
        .header("amz-sdk-invocation-id", uuid::Uuid::new_v4().to_string())
        .header("amz-sdk-request", KIRO_IDC_AMZ_SDK_REQUEST)
        .header("connection", "close")
        .header("x-amz-user-agent", idc_refresh_amz_user_agent())
        .header("accept", "*/*")
        .header("user-agent", idc_refresh_user_agent())
        .json(&IdcRefreshRequest {
            client_id,
            client_secret,
            refresh_token,
            grant_type: "refresh_token".to_string(),
        })
        .send()
        .await
        .map_err(|source| TransientRefreshError {
            message: format!("AWS Bedrock authentication refresh request failed: {source}"),
            retry_after: Some(DEFAULT_TRANSIENT_REFRESH_COOLDOWN),
        })?;
    if !response.status().is_success() {
        let status = response.status();
        let retry_after = crate::provider::retry_after_header_duration(response.headers());
        let body = response.text().await.unwrap_or_default();
        if is_terminal_refresh_auth_failure(status.as_u16(), &body) {
            return Err(TerminalRefreshAuthError {
                message: format!("authentication credentials rejected: {status} {body}"),
            }
            .into());
        }
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
            return Err(TransientRefreshError {
                message: format!(
                    "AWS Bedrock authentication refresh temporarily failed: {status} {body}"
                ),
                retry_after: retry_after.or(Some(DEFAULT_TRANSIENT_REFRESH_COOLDOWN)),
            }
            .into());
        }
        bail!("AWS Bedrock authentication refresh failed: {status} {body}");
    }
    let payload: IdcRefreshResponse = response.json().await.context("parse idc refresh")?;
    let mut next_auth = auth.clone();
    next_auth.access_token = Some(payload.access_token);
    if let Some(refresh_token) = payload.refresh_token {
        next_auth.refresh_token = Some(refresh_token);
    }
    if let Some(profile_arn) = payload.profile_arn {
        next_auth.profile_arn = Some(profile_arn);
    }
    next_auth.expires_at =
        derive_refreshed_expires_at(next_auth.access_token.as_deref(), payload.expires_in);
    Ok(next_auth)
}

fn provider_client(proxy: Option<&ProviderProxyConfig>) -> anyhow::Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder();
    if let Some(proxy_config) = proxy {
        let mut proxy = reqwest::Proxy::all(&proxy_config.proxy_url)?;
        if let Some(username) = proxy_config.proxy_username.as_deref() {
            proxy =
                proxy.basic_auth(username, proxy_config.proxy_password.as_deref().unwrap_or(""));
        }
        builder = builder.proxy(proxy);
    }
    Ok(builder.build()?)
}

fn derive_refreshed_expires_at(
    access_token: Option<&str>,
    expires_in: Option<i64>,
) -> Option<String> {
    if let Some(expires_in) = expires_in.filter(|value| *value > 0) {
        return Some((Utc::now() + Duration::seconds(expires_in)).to_rfc3339());
    }
    access_token.and_then(jwt_exp_to_rfc3339)
}

fn jwt_exp_to_rfc3339(token: &str) -> Option<String> {
    access_token_expiry(token).map(|value| value.to_rfc3339())
}

fn access_token_expiry(token: &str) -> Option<DateTime<Utc>> {
    let payload = token.split('.').nth(1)?;
    let decoded = URL_SAFE_NO_PAD.decode(payload.as_bytes()).ok()?;
    let value: Value = serde_json::from_slice(&decoded).ok()?;
    let exp = value.get("exp")?.as_i64()?;
    DateTime::from_timestamp(exp, 0)
}

fn parse_rfc3339_utc(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|value| value.with_timezone(&Utc))
}

fn is_terminal_refresh_auth_failure(status: u16, body: &str) -> bool {
    status == 401
        || (status == 400
            && body.contains("\"invalid_grant\"")
            && body.contains("Invalid refresh token provided"))
}

fn refresh_lock_for_account(account_name: &str) -> anyhow::Result<Arc<tokio::sync::Mutex<()>>> {
    let mut locks = REFRESH_LOCKS
        .lock()
        .map_err(|_| anyhow!("kiro refresh lock registry poisoned"))?;
    Ok(locks
        .entry(account_name.to_string())
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone())
}

fn social_refresh_user_agent(machine_id: &str) -> String {
    format!("KiroIDE-{DEFAULT_KIRO_VERSION}-{machine_id}")
}

fn idc_refresh_amz_user_agent() -> String {
    format!("aws-sdk-js/{KIRO_IDC_AWS_SDK_VERSION} KiroIDE-{DEFAULT_KIRO_VERSION}")
}

fn idc_refresh_user_agent() -> String {
    format!(
        "aws-sdk-js/{KIRO_IDC_AWS_SDK_VERSION} ua/2.1 os/{DEFAULT_SYSTEM_VERSION} lang/js \
         md/nodejs#{DEFAULT_NODE_VERSION} m/E"
    )
}

fn account_id_from_auth_json(auth_json: &str) -> Option<String> {
    let value = serde_json::from_str::<Value>(auth_json).ok()?;
    optional_json_string(&value, &["accountId", "account_id"])
}

fn user_id_from_auth_json(auth_json: &str) -> Option<String> {
    let value = serde_json::from_str::<Value>(auth_json).ok()?;
    optional_json_string(&value, &["userId", "user_id"])
}

fn optional_json_string(value: &Value, keys: &[&str]) -> Option<String> {
    keys.iter()
        .find_map(|key| value.get(*key).and_then(Value::as_str))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

#[cfg(test)]
#[allow(
    clippy::await_holding_lock,
    reason = "Kiro refresh tests serialize process-wide upstream env var overrides across awaited \
              requests"
)]
mod tests {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    };

    use axum::{
        extract::{Query, State},
        http::{header, StatusCode},
        response::IntoResponse,
        routing::{get, post},
        Json, Router,
    };
    use llm_access_core::store::{
        EmptyProviderRouteStore, ProviderKiroAuthUpdate, ProviderKiroRoute, ProviderProxyConfig,
        ProviderRouteStore,
    };
    use serde_json::json;

    #[derive(Default)]
    struct CaptureStore {
        updates: Mutex<Vec<ProviderKiroAuthUpdate>>,
    }

    #[async_trait::async_trait]
    impl llm_access_core::store::ProviderRouteStore for CaptureStore {
        async fn resolve_codex_route(
            &self,
            _key: &llm_access_core::store::AuthenticatedKey,
        ) -> anyhow::Result<Option<llm_access_core::store::ProviderCodexRoute>> {
            Ok(None)
        }

        async fn resolve_codex_account_route(
            &self,
            _account_name: &str,
        ) -> anyhow::Result<Option<llm_access_core::store::ProviderCodexRoute>> {
            Ok(None)
        }

        async fn resolve_kiro_route(
            &self,
            _key: &llm_access_core::store::AuthenticatedKey,
        ) -> anyhow::Result<Option<ProviderKiroRoute>> {
            Ok(None)
        }

        async fn save_kiro_auth_update(
            &self,
            update: ProviderKiroAuthUpdate,
        ) -> anyhow::Result<()> {
            self.updates.lock().expect("updates").push(update);
            Ok(())
        }

        async fn save_codex_auth_update(
            &self,
            _update: llm_access_core::store::ProviderCodexAuthUpdate,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }

    struct ReloadingCaptureStore {
        route: Mutex<ProviderKiroRoute>,
        updates: Mutex<Vec<ProviderKiroAuthUpdate>>,
    }

    impl ReloadingCaptureStore {
        fn new(route: ProviderKiroRoute) -> Self {
            Self {
                route: Mutex::new(route),
                updates: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait::async_trait]
    impl ProviderRouteStore for ReloadingCaptureStore {
        async fn resolve_codex_route(
            &self,
            _key: &llm_access_core::store::AuthenticatedKey,
        ) -> anyhow::Result<Option<llm_access_core::store::ProviderCodexRoute>> {
            Ok(None)
        }

        async fn resolve_codex_account_route(
            &self,
            _account_name: &str,
        ) -> anyhow::Result<Option<llm_access_core::store::ProviderCodexRoute>> {
            Ok(None)
        }

        async fn resolve_kiro_route(
            &self,
            _key: &llm_access_core::store::AuthenticatedKey,
        ) -> anyhow::Result<Option<ProviderKiroRoute>> {
            Ok(Some(self.route.lock().expect("route").clone()))
        }

        async fn resolve_kiro_account_route(
            &self,
            account_name: &str,
        ) -> anyhow::Result<Option<ProviderKiroRoute>> {
            let route = self.route.lock().expect("route");
            Ok((route.account_name == account_name).then(|| route.clone()))
        }

        async fn save_kiro_auth_update(
            &self,
            update: ProviderKiroAuthUpdate,
        ) -> anyhow::Result<()> {
            let mut route = self.route.lock().expect("route");
            route.auth_json.clone_from(&update.auth_json);
            route.profile_arn.clone_from(&update.profile_arn);
            drop(route);
            self.updates.lock().expect("updates").push(update);
            Ok(())
        }

        async fn save_codex_auth_update(
            &self,
            _update: llm_access_core::store::ProviderCodexAuthUpdate,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }

    struct RefreshUpstreamState {
        calls: AtomicUsize,
        status: StatusCode,
    }

    async fn fake_social_refresh(
        State(state): State<Arc<RefreshUpstreamState>>,
    ) -> impl IntoResponse {
        state.calls.fetch_add(1, Ordering::SeqCst);
        if state.status.is_success() {
            return Json(json!({
                "accessToken": "refreshed-access-token",
                "refreshToken": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "expiresIn": 3600
            }))
            .into_response();
        }
        (
            state.status,
            [(header::RETRY_AFTER, "60")],
            Json(json!({"message": "Too many requests. Please try again later."})),
        )
            .into_response()
    }

    async fn spawn_social_refresh_upstream(state: Arc<RefreshUpstreamState>) -> String {
        let app = Router::new()
            .route("/refreshToken", post(fake_social_refresh))
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind social refresh upstream");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve social refresh upstream");
        });
        format!("http://{addr}")
    }

    #[derive(Default)]
    struct CapturedProfileFallback {
        usage_queries: Mutex<Vec<Option<String>>>,
        list_profile_calls: Mutex<usize>,
    }

    fn static_kiro_route_with_auth_json(auth_json: &str) -> ProviderKiroRoute {
        ProviderKiroRoute {
            account_name: "kiro-a".to_string(),
            account_group_id_at_event: None,
            route_strategy_at_event: llm_access_core::provider::RouteStrategy::Auto,
            auth_json: auth_json.to_string(),
            pool_strategy: llm_access_core::store::default_kiro_pool_strategy(),
            profile_arn: None,
            api_region: "us-east-1".to_string(),
            upstream_headers_timeout_ms:
                llm_access_core::store::DEFAULT_KIRO_UPSTREAM_HEADERS_TIMEOUT_MS,
            stream_idle_timeout_ms: llm_access_core::store::DEFAULT_KIRO_STREAM_IDLE_TIMEOUT_MS,
            moderation_enabled: true,
            request_validation_enabled: true,
            cache_estimation_enabled: true,
            zero_cache_debug_enabled: false,
            full_request_logging_enabled: false,
            policy_fallback_enabled: false,
            policy_fallback_model: llm_access_core::store::default_kiro_policy_fallback_model(),
            remote_media_resolution_enabled: false,
            latency_routing_enabled: true,
            thinking_guard_enabled: false,
            model_name_map_json: "{}".to_string(),
            model_group_preferred_account_names: std::collections::BTreeMap::new(),
            cache_kmodels_json: llm_access_core::store::default_kiro_cache_kmodels_json(),
            cache_policy_json: llm_access_core::store::default_kiro_cache_policy_json(),
            context_usage_min_request_tokens:
                llm_access_core::store::DEFAULT_KIRO_CONTEXT_USAGE_MIN_REQUEST_TOKENS,
            compact_trigger_tokens: llm_access_core::store::DEFAULT_KIRO_COMPACT_TRIGGER_TOKENS,
            prefix_cache_mode: llm_access_core::store::DEFAULT_KIRO_PREFIX_CACHE_MODE.to_string(),
            prefix_cache_max_tokens: llm_access_core::store::DEFAULT_KIRO_PREFIX_CACHE_MAX_TOKENS,
            prefix_cache_entry_ttl_seconds:
                llm_access_core::store::DEFAULT_KIRO_PREFIX_CACHE_ENTRY_TTL_SECONDS,
            conversation_anchor_max_entries:
                llm_access_core::store::DEFAULT_KIRO_CONVERSATION_ANCHOR_MAX_ENTRIES,
            conversation_anchor_ttl_seconds:
                llm_access_core::store::DEFAULT_KIRO_CONVERSATION_ANCHOR_TTL_SECONDS,
            billable_model_multipliers_json:
                llm_access_core::store::default_kiro_billable_model_multipliers_json(),
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            preferred_pool_strategy: llm_access_core::store::default_kiro_pool_strategy(),
            account_request_max_concurrency: None,
            account_request_rpm_limit: llm_access_core::store::DEFAULT_KIRO_CHANNEL_RPM_LIMIT,
            account_request_min_start_interval_ms: None,
            proxy: None,
            routing_identity: "kiro-a".to_string(),
            cached_status: None,
            cached_remaining_credits: None,
            cached_balance: None,
            cached_cache: None,
            status_refresh_interval_seconds: 300,
            minimum_remaining_credits_before_block: 0.0,
            manual_usage_limit: None,
        }
    }

    fn social_route(
        account_name: &str,
        access_token: &str,
        expires_in_seconds: i64,
    ) -> ProviderKiroRoute {
        let expires_at =
            (chrono::Utc::now() + chrono::Duration::seconds(expires_in_seconds)).to_rfc3339();
        let mut route = static_kiro_route_with_auth_json(
            &json!({
                "name": account_name,
                "accessToken": access_token,
                "refreshToken": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "expiresAt": expires_at,
                "machineId": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "authMethod": "social",
                "provider": "github"
            })
            .to_string(),
        );
        route.account_name = account_name.to_string();
        route.routing_identity = account_name.to_string();
        route
    }

    async fn fake_usage_limits(
        State(captured): State<Arc<CapturedProfileFallback>>,
        Query(query): Query<std::collections::HashMap<String, String>>,
    ) -> impl IntoResponse {
        captured
            .usage_queries
            .lock()
            .expect("usage queries")
            .push(query.get("profileArn").cloned());
        Json(json!({
            "subscriptionInfo": {"subscriptionTitle": "Pro"},
            "usageBreakdownList": [{
                "currentUsageWithPrecision": 1.0,
                "usageLimitWithPrecision": 100.0,
                "bonuses": [],
                "nextDateReset": 900.0
            }],
            "userInfo": {"userId": "user-1"}
        }))
    }

    async fn fake_list_available_profiles(
        State(captured): State<Arc<CapturedProfileFallback>>,
    ) -> impl IntoResponse {
        *captured
            .list_profile_calls
            .lock()
            .expect("list profile calls") += 1;
        Json(json!({
            "profiles": [{
                "arn": "arn:aws:codewhisperer:us-east-1:123456789012:profile/PROFILE1",
                "name": "Default"
            }]
        }))
    }

    async fn spawn_profile_fallback_upstream(captured: Arc<CapturedProfileFallback>) -> String {
        let app = Router::new()
            .route("/getUsageLimits", get(fake_usage_limits))
            .route("/ListAvailableProfiles", post(fake_list_available_profiles))
            .with_state(captured);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind profile fallback upstream");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve profile fallback upstream");
        });
        format!("http://{}", addr)
    }

    fn clear_kiro_upstream_envs() {
        std::env::remove_var("KIRO_RUNTIME_UPSTREAM_BASE_URL");
        std::env::remove_var("KIRO_MANAGEMENT_UPSTREAM_BASE_URL");
        std::env::remove_var("KIRO_AUTH_UPSTREAM_BASE_URL");
        std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    }

    #[test]
    fn terminal_refresh_auth_failure_matches_refresh_contract() {
        let body =
            r#"{"error":"invalid_grant","error_description":"Invalid refresh token provided"}"#;

        assert!(super::is_terminal_refresh_auth_failure(400, body));
        assert!(super::is_terminal_refresh_auth_failure(401, r#"{"message":"Bad credentials"}"#));
        assert!(!super::is_terminal_refresh_auth_failure(400, r#"{"error":"invalid_client"}"#));
    }

    #[test]
    fn terminal_refresh_auth_update_disables_account_without_provider_branding() {
        let route = static_kiro_route_with_auth_json(
            r#"{
                "refreshToken":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "authMethod":"social",
                "provider":"github"
            }"#,
        );
        let auth = super::parse_route_auth(&route).expect("parse auth");
        let error = super::TerminalRefreshAuthError {
            message: "authentication credentials rejected: 401 Unauthorized".to_string(),
        };

        let update = super::terminal_refresh_auth_update(&route, &auth, &error)
            .expect("build disabled update");

        assert_eq!(update.status, llm_access_core::store::KEY_STATUS_DISABLED);
        assert_eq!(
            update.last_error.as_deref(),
            Some("authentication credentials rejected: 401 Unauthorized")
        );
        assert!(!update
            .last_error
            .as_deref()
            .expect("last error")
            .to_ascii_lowercase()
            .contains("kiro"));
        let disabled: serde_json::Value =
            serde_json::from_str(&update.auth_json).expect("parse disabled auth");
        assert_eq!(disabled["disabled"], true);
        assert_eq!(disabled["disabledReason"], "invalid_refresh_token");
    }

    #[test]
    fn kiro_upstream_defaults_split_runtime_and_management_domains() {
        let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
            .lock()
            .expect("kiro upstream env lock");
        clear_kiro_upstream_envs();

        assert_eq!(
            super::runtime_upstream_base_url("us-east-1"),
            "https://runtime.us-east-1.kiro.dev"
        );
        assert_eq!(
            super::management_upstream_base_url("us-east-1"),
            "https://management.us-east-1.kiro.dev"
        );
    }

    #[test]
    fn kiro_legacy_upstream_env_still_overrides_both_endpoint_families() {
        let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
            .lock()
            .expect("kiro upstream env lock");
        clear_kiro_upstream_envs();
        std::env::set_var("KIRO_UPSTREAM_BASE_URL", "http://127.0.0.1:19090/");

        assert_eq!(super::runtime_upstream_base_url("us-east-1"), "http://127.0.0.1:19090");
        assert_eq!(super::management_upstream_base_url("us-east-1"), "http://127.0.0.1:19090");

        clear_kiro_upstream_envs();
    }

    #[test]
    fn kiro_split_upstream_envs_override_legacy_and_drive_host_headers() {
        let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
            .lock()
            .expect("kiro upstream env lock");
        clear_kiro_upstream_envs();
        std::env::set_var("KIRO_UPSTREAM_BASE_URL", "https://q.us-east-1.amazonaws.com");
        std::env::set_var("KIRO_RUNTIME_UPSTREAM_BASE_URL", "https://runtime.us-east-1.kiro.dev/");
        std::env::set_var("KIRO_MANAGEMENT_UPSTREAM_BASE_URL", "http://127.0.0.1:19091/");

        assert_eq!(
            super::runtime_upstream_base_url("us-east-1"),
            "https://runtime.us-east-1.kiro.dev"
        );
        assert_eq!(super::management_upstream_base_url("us-east-1"), "http://127.0.0.1:19091");
        assert_eq!(
            super::upstream_host_header("https://runtime.us-east-1.kiro.dev/mcp")
                .expect("runtime host"),
            "runtime.us-east-1.kiro.dev"
        );
        assert_eq!(
            super::upstream_host_header("http://127.0.0.1:19091/getUsageLimits")
                .expect("management host"),
            "127.0.0.1:19091"
        );

        clear_kiro_upstream_envs();
    }

    #[tokio::test]
    async fn usage_refresh_uses_fixed_builder_id_profile_arn_and_persists_it() {
        let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
            .lock()
            .expect("kiro upstream env lock");
        clear_kiro_upstream_envs();
        let captured = Arc::new(CapturedProfileFallback::default());
        let upstream_base = spawn_profile_fallback_upstream(captured.clone()).await;
        std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);

        let route = static_kiro_route_with_auth_json(
            r#"{
                "accessToken":"kiro-upstream-token",
                "machineId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "authMethod":"idc",
                "provider":"aws"
            }"#,
        );
        let store = Arc::new(CaptureStore::default());

        let _ = super::fetch_usage_limits_for_route(&route, store.as_ref(), false)
            .await
            .expect("usage refresh should succeed");

        let usage_queries = captured.usage_queries.lock().expect("usage queries");
        assert_eq!(usage_queries.as_slice(), &[Some(
            "arn:aws:codewhisperer:us-east-1:638616132270:profile/AAAACCCCXXXX".to_string()
        )]);
        drop(usage_queries);

        let updates = store.updates.lock().expect("updates");
        assert_eq!(updates.len(), 1);
        assert_eq!(
            updates[0].profile_arn.as_deref(),
            Some("arn:aws:codewhisperer:us-east-1:638616132270:profile/AAAACCCCXXXX")
        );
        assert!(updates[0].auth_json.contains("AAAACCCCXXXX"));
        drop(updates);
        clear_kiro_upstream_envs();
    }

    #[tokio::test]
    async fn usage_refresh_fetches_profile_from_list_available_profiles_for_external_idp() {
        let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
            .lock()
            .expect("kiro upstream env lock");
        clear_kiro_upstream_envs();
        let captured = Arc::new(CapturedProfileFallback::default());
        let upstream_base = spawn_profile_fallback_upstream(captured.clone()).await;
        std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);

        let route = static_kiro_route_with_auth_json(
            r#"{
                "accessToken":"kiro-upstream-token",
                "machineId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "authMethod":"external_idp",
                "provider":"Internal"
            }"#,
        );

        let _ = super::fetch_usage_limits_for_route(&route, &EmptyProviderRouteStore, false)
            .await
            .expect("usage refresh should succeed");

        assert_eq!(
            *captured
                .list_profile_calls
                .lock()
                .expect("list profile calls"),
            super::KIRO_STANDARD_PROFILE_REGIONS.len()
        );
        let usage_queries = captured.usage_queries.lock().expect("usage queries");
        assert_eq!(usage_queries.as_slice(), &[Some(
            "arn:aws:codewhisperer:us-east-1:123456789012:profile/PROFILE1".to_string()
        )]);
        drop(usage_queries);
        clear_kiro_upstream_envs();
    }

    #[tokio::test]
    async fn concurrent_stale_callers_share_one_social_refresh() {
        let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
            .lock()
            .expect("kiro upstream env lock");
        clear_kiro_upstream_envs();
        let state = Arc::new(RefreshUpstreamState {
            calls: AtomicUsize::new(0),
            status: StatusCode::OK,
        });
        let upstream_base = spawn_social_refresh_upstream(state.clone()).await;
        std::env::set_var("KIRO_AUTH_UPSTREAM_BASE_URL", upstream_base);
        let route = Arc::new(social_route("refresh-singleflight", "stale-token", -60));
        let store = Arc::new(ReloadingCaptureStore::new(route.as_ref().clone()));

        let calls = (0..12).map(|_| {
            let route = Arc::clone(&route);
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                super::ensure_context_for_route(route.as_ref(), store.as_ref(), false).await
            })
        });
        for call in calls {
            let context = call
                .await
                .expect("refresh task")
                .expect("shared refresh should succeed");
            assert_eq!(context.access_token, "refreshed-access-token");
        }

        assert_eq!(state.calls.load(Ordering::SeqCst), 1);
        assert_eq!(store.updates.lock().expect("updates").len(), 1);
        clear_kiro_upstream_envs();
    }

    #[tokio::test]
    async fn proactive_refresh_429_uses_valid_token_and_shares_cooldown() {
        let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
            .lock()
            .expect("kiro upstream env lock");
        clear_kiro_upstream_envs();
        let state = Arc::new(RefreshUpstreamState {
            calls: AtomicUsize::new(0),
            status: StatusCode::TOO_MANY_REQUESTS,
        });
        let upstream_base = spawn_social_refresh_upstream(state.clone()).await;
        std::env::set_var("KIRO_AUTH_UPSTREAM_BASE_URL", upstream_base);
        let route = social_route("refresh-valid-429", "still-valid-token", 5 * 60);
        let store = ReloadingCaptureStore::new(route.clone());

        let first = super::ensure_context_for_route(&route, &store, false)
            .await
            .expect("proactive refresh may use the unexpired token");
        let second = super::ensure_context_for_route(&route, &store, false)
            .await
            .expect("cooldown may reuse the unexpired token");

        assert_eq!(first.access_token, "still-valid-token");
        assert_eq!(second.access_token, "still-valid-token");
        assert_eq!(state.calls.load(Ordering::SeqCst), 1);
        clear_kiro_upstream_envs();
    }

    #[tokio::test]
    async fn expired_refresh_429_is_cooled_down_without_repeated_upstream_calls() {
        let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
            .lock()
            .expect("kiro upstream env lock");
        clear_kiro_upstream_envs();
        let state = Arc::new(RefreshUpstreamState {
            calls: AtomicUsize::new(0),
            status: StatusCode::TOO_MANY_REQUESTS,
        });
        let upstream_base = spawn_social_refresh_upstream(state.clone()).await;
        std::env::set_var("KIRO_AUTH_UPSTREAM_BASE_URL", upstream_base);
        let route = social_route("refresh-expired-429", "expired-token", -60);
        let store = ReloadingCaptureStore::new(route.clone());

        let first = super::ensure_context_for_route(&route, &store, false)
            .await
            .expect_err("expired token cannot be reused");
        let second = super::ensure_context_for_route(&route, &store, false)
            .await
            .expect_err("account cooldown should remain retryable");

        assert!(first
            .to_string()
            .contains("AWS Bedrock authentication refresh"));
        assert!(!first.to_string().to_ascii_lowercase().contains("kiro"));
        assert!(second
            .to_string()
            .contains("AWS Bedrock authentication refresh"));
        assert_eq!(state.calls.load(Ordering::SeqCst), 1);
        clear_kiro_upstream_envs();
    }

    #[tokio::test]
    async fn forced_refresh_reuses_newer_auth_persisted_by_another_caller() {
        let initial = social_route("force-reload-latest", "initial-token", -60);
        let latest = social_route("force-reload-latest", "newer-token", 60 * 60);
        let store = ReloadingCaptureStore::new(latest);

        let context = super::ensure_context_for_route(&initial, &store, true)
            .await
            .expect("newer stored authentication should be reused");

        assert_eq!(context.access_token, "newer-token");
    }

    #[tokio::test]
    async fn refresh_coordinator_limits_each_proxy_without_blocking_other_egress() {
        let coordinator = super::RefreshCoordinator::with_limits(2, 1);
        let mut route_a = social_route("proxy-a-1", "token", 60 * 60);
        route_a.proxy = Some(ProviderProxyConfig {
            proxy_url: "http://proxy-a.invalid".to_string(),
            proxy_username: None,
            proxy_password: None,
        });
        let mut route_b = social_route("proxy-b-1", "token", 60 * 60);
        route_b.proxy = Some(ProviderProxyConfig {
            proxy_url: "http://proxy-b.invalid".to_string(),
            proxy_username: None,
            proxy_password: None,
        });

        let first_proxy_a = coordinator
            .acquire(&route_a)
            .await
            .expect("first proxy permit");
        assert!(tokio::time::timeout(
            std::time::Duration::from_millis(20),
            coordinator.acquire(&route_a),
        )
        .await
        .is_err());
        let proxy_b = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            coordinator.acquire(&route_b),
        )
        .await
        .expect("other proxy must not be blocked")
        .expect("other proxy permit");

        drop(proxy_b);
        drop(first_proxy_a);
    }

    #[tokio::test]
    async fn refresh_coordinator_enforces_global_limit_across_proxies() {
        let coordinator = super::RefreshCoordinator::with_limits(1, 1);
        let mut route_a = social_route("global-a", "token", 60 * 60);
        route_a.proxy = Some(ProviderProxyConfig {
            proxy_url: "http://global-proxy-a.invalid".to_string(),
            proxy_username: None,
            proxy_password: None,
        });
        let mut route_b = social_route("global-b", "token", 60 * 60);
        route_b.proxy = Some(ProviderProxyConfig {
            proxy_url: "http://global-proxy-b.invalid".to_string(),
            proxy_username: None,
            proxy_password: None,
        });

        let first = coordinator.acquire(&route_a).await.expect("first permit");
        assert!(tokio::time::timeout(
            std::time::Duration::from_millis(20),
            coordinator.acquire(&route_b),
        )
        .await
        .is_err());
        drop(first);
        tokio::time::timeout(std::time::Duration::from_millis(100), coordinator.acquire(&route_b))
            .await
            .expect("global waiter should proceed after release")
            .expect("global permit");
    }

    #[tokio::test]
    async fn refresh_coordinator_wakes_waiters_when_dynamic_limit_increases() {
        let coordinator = Arc::new(super::RefreshCoordinator::with_limits(1, 1));
        let route = social_route("dynamic-increase", "token", 60 * 60);
        let first = coordinator.acquire(&route).await.expect("first permit");
        let waiter = tokio::spawn({
            let coordinator = Arc::clone(&coordinator);
            let route = route.clone();
            async move { coordinator.acquire(&route).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        coordinator.configure(2, 2).expect("raise dynamic limits");
        let second = tokio::time::timeout(std::time::Duration::from_millis(100), waiter)
            .await
            .expect("waiter should wake after the limit increases")
            .expect("waiter task")
            .expect("second permit");

        drop(second);
        drop(first);
    }

    #[tokio::test]
    async fn refresh_coordinator_applies_lower_dynamic_limits_to_waiters() {
        let coordinator = super::RefreshCoordinator::with_limits(2, 2);
        let route = social_route("dynamic-limit", "token", 60 * 60);
        let first = coordinator.acquire(&route).await.expect("first permit");
        let second = coordinator.acquire(&route).await.expect("second permit");

        coordinator.configure(1, 1).expect("lower dynamic limits");
        assert!(tokio::time::timeout(
            std::time::Duration::from_millis(20),
            coordinator.acquire(&route),
        )
        .await
        .is_err());
        drop(first);
        assert!(tokio::time::timeout(
            std::time::Duration::from_millis(20),
            coordinator.acquire(&route),
        )
        .await
        .is_err());
        drop(second);
        tokio::time::timeout(std::time::Duration::from_millis(100), coordinator.acquire(&route))
            .await
            .expect("waiter should proceed after active refreshes drain")
            .expect("permit after dynamic limit");
    }
}
