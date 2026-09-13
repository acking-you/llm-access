//! Administrative identity, allowance, catalog, and billed-usage snapshots.
//!
//! These calls run only on explicit operator refreshes or the low-frequency
//! background maintenance loop. The durable control plane stores the
//! last-good result so account list rendering never performs an upstream N+1
//! request and transient failures do not erase useful state.

use std::{fmt, time::Duration};

use anyhow::{Context, anyhow};
use llm_access_core::store::{
    AdminCursorAccountCredential, AdminCursorModelBilledUsage, AdminCursorUpstreamIdentity,
    AdminCursorUpstreamModel, AdminCursorUpstreamPlan, AdminCursorUpstreamSnapshot,
    AdminCursorUpstreamUsage, CursorUpstream,
};
use serde_json::{Value, json};

const CURSOR_CONNECT_USER_AGENT: &str = "connect-es/1.6.1";
const ANTIGRAVITY_USER_AGENT: &str = "antigravity/1.0";
const ANTIGRAVITY_LOAD_PROJECT_ENDPOINTS: &[&str] = &[
    "https://cloudcode-pa.googleapis.com/v1internal:loadCodeAssist",
    "https://daily-cloudcode-pa.googleapis.com/v1internal:loadCodeAssist",
    "https://daily-cloudcode-pa.sandbox.googleapis.com/v1internal:loadCodeAssist",
];
const ANTIGRAVITY_MODELS_ENDPOINTS: &[&str] = &[
    "https://daily-cloudcode-pa.sandbox.googleapis.com/v1internal:fetchAvailableModels",
    "https://daily-cloudcode-pa.googleapis.com/v1internal:fetchAvailableModels",
    "https://cloudcode-pa.googleapis.com/v1internal:fetchAvailableModels",
];

#[derive(Debug)]
struct SnapshotUpstreamStatus {
    provider: &'static str,
    status: u16,
}

impl fmt::Display for SnapshotUpstreamStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} upstream returned HTTP {}", self.provider, self.status)
    }
}

impl std::error::Error for SnapshotUpstreamStatus {}

/// Whether a metadata snapshot failed because its bearer was rejected.
pub fn is_snapshot_authentication_error(error: &anyhow::Error) -> bool {
    snapshot_http_status(error) == Some(401)
}

/// HTTP status retained through snapshot error context, without its response
/// body.
pub fn snapshot_http_status(error: &anyhow::Error) -> Option<u16> {
    error.chain().find_map(|cause| {
        cause
            .downcast_ref::<SnapshotUpstreamStatus>()
            .map(|status| status.status)
    })
}

/// Snapshot together with identity fields promoted onto the account row for
/// search and compact inventory rendering.
#[derive(Debug, Clone, PartialEq)]
pub struct RefreshedAdminCursorSnapshot {
    pub email: Option<String>,
    pub user_id: Option<String>,
    pub snapshot: AdminCursorUpstreamSnapshot,
}

/// Query the upstream APIs owned by the credential's provider.
pub async fn fetch_admin_cursor_snapshot(
    credential: &AdminCursorAccountCredential,
) -> anyhow::Result<RefreshedAdminCursorSnapshot> {
    let auth: Value = serde_json::from_str(&credential.auth_json)
        .context("managed Cursor account auth is not valid JSON")?;
    let access_token = json_string(&auth, &["accessToken", "access_token", "access"])
        .ok_or_else(|| anyhow!("managed Cursor account has no access token"))?;
    let client = llm_access_support::provider_http::apply_provider_proxy(
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30)),
        credential.proxy.as_ref(),
    )?
    .build()
    .context("build Cursor account snapshot client")?;

    match credential.upstream_provider {
        CursorUpstream::Cursor => fetch_cursor_snapshot(&client, &access_token).await,
        CursorUpstream::Grok => fetch_grok_snapshot(&client, &access_token, credential).await,
        CursorUpstream::GrokBot => fetch_grok_bot_snapshot(&client, &access_token, &auth).await,
        CursorUpstream::Antigravity => fetch_antigravity_snapshot(&client, &access_token).await,
    }
}

async fn fetch_grok_bot_snapshot(
    client: &reqwest::Client,
    token: &str,
    auth: &Value,
) -> anyhow::Result<RefreshedAdminCursorSnapshot> {
    fetch_grok_bot_snapshot_at(client, token, auth, &crate::config::cursor_auth_base_url()).await
}

async fn fetch_grok_bot_snapshot_at(
    client: &reqwest::Client,
    token: &str,
    auth: &Value,
    base: &str,
) -> anyhow::Result<RefreshedAdminCursorSnapshot> {
    let call = |service: &'static str, method: &'static str| {
        let mut request = client
            .post(format!("{}/{service}/{method}", base.trim_end_matches('/')))
            .bearer_auth(token)
            .header("connect-protocol-version", "1")
            .header("x-cursor-client-type", "sand")
            .header("x-cursor-client-version", "0.30.0")
            .header("x-sand-box-namespace", "prod")
            .header("x-ghost-mode", "true")
            .json(&json!({}));
        if let Some(team) = auth
            .get("selectedTeamId")
            .and_then(|v| v.as_i64().or_else(|| v.as_str()?.parse().ok()))
            .filter(|team| *team > 0 && *team <= 9_007_199_254_740_991)
        {
            request = request.header("x-cursor-team-id", team.to_string());
        }
        async move {
            let response = request.send().await?;
            if !response.status().is_success() {
                return Err(anyhow::Error::new(SnapshotUpstreamStatus {
                    provider: "Grok Bot",
                    status: response.status().as_u16(),
                }));
            }
            response.json::<Value>().await.map_err(anyhow::Error::from)
        }
    };
    let (me, status, models) = tokio::join!(
        call("aiserver.v1.DashboardService", "GetMe"),
        call("aiserver.v1.DashboardService", "GetSandUsageStatus"),
        call("agent.v1.AgentService", "GetUsableModels")
    );
    let me = me.context("fetch Grok Bot identity")?;
    let status = status.context("fetch Grok Bot allowance")?;
    let mut warnings = Vec::new();
    let models = match models {
        Ok(value) => parse_cursor_models(&value),
        Err(_) => {
            warnings.push(
                "Cursor model catalog is unavailable; explicit Grok Bot model ids remain accepted \
                 for upstream validation"
                    .into(),
            );
            Vec::new()
        },
    };
    let identity = AdminCursorUpstreamIdentity {
        email: value_string(&me, "email"),
        user_id: value_string(&me, "userId")
            .or_else(|| value_i64(&me, "userId").map(|v| v.to_string())),
        first_name: value_string(&me, "firstName"),
        last_name: value_string(&me, "lastName"),
        subscription_tier: value_string(&status, "grokPlanLabel")
            .or_else(|| value_string(&status, "includedUsageSuperGrokPlan")),
    };
    Ok(RefreshedAdminCursorSnapshot {
        email: identity.email.clone(),
        user_id: identity.user_id.clone(),
        snapshot: AdminCursorUpstreamSnapshot {
            reset_credits: None,
            identity,
            plan: None,
            usage: Some(AdminCursorUpstreamUsage {
                total_percent_used: status.get("usagePercent").and_then(Value::as_f64),
                // These are proto3 booleans: omitted fields decode to false in
                // the official client. Older stored snapshots retain None.
                has_available_usage: Some(status["hasAvailableUsage"] == true),
                has_non_zero_included_limit: Some(status["hasNonZeroIncludedLimit"] == true),
                uses_pooled_enterprise_allowance: Some(
                    status["usesPooledEnterpriseAllowance"] == true,
                ),
                on_demand_enabled: status
                    .get("onDemandSettings")
                    .map(|settings| settings["enabled"] == true),
                period_start: value_string(&status, "currentPeriodStart"),
                period_end: value_string(&status, "nextResetTimestampUtc"),
                ..Default::default()
            }),
            models,
            model_billed_usage: Vec::new(),
            cost_source: None,
            warnings,
        },
    })
}

async fn fetch_cursor_snapshot(
    client: &reqwest::Client,
    access_token: &str,
) -> anyhow::Result<RefreshedAdminCursorSnapshot> {
    let base = crate::config::cursor_auth_base_url();
    let me_call = post_cursor_dashboard(client, &base, access_token, "GetMe", json!({}));
    let plan_call = post_cursor_dashboard(client, &base, access_token, "GetPlanInfo", json!({}));
    let usage_call =
        post_cursor_dashboard(client, &base, access_token, "GetCurrentPeriodUsage", json!({}));
    let models_call = post_cursor_agent(client, &base, access_token, "GetUsableModels", json!({}));
    let (me, plan_result, usage_result, models_result) =
        tokio::join!(me_call, plan_call, usage_call, models_call);
    let me = me.context("fetch Cursor identity")?;
    let mut warnings = Vec::new();
    let current_usage = match usage_result {
        Ok(value) => Some(value),
        Err(error) => {
            warnings.push(format!("Cursor GetCurrentPeriodUsage failed: {error}"));
            None
        },
    };
    let models = match models_result {
        Ok(value) => parse_cursor_models(&value),
        Err(error) => {
            warnings.push(format!("Cursor GetUsableModels failed: {error}"));
            Vec::new()
        },
    };
    let identity = AdminCursorUpstreamIdentity {
        email: value_string(&me, "email"),
        user_id: value_i64(&me, "userId").map(|value| value.to_string()),
        first_name: value_string(&me, "firstName"),
        last_name: value_string(&me, "lastName"),
        subscription_tier: plan_result
            .as_ref()
            .ok()
            .and_then(|value| value.pointer("/planInfo/planName"))
            .and_then(Value::as_str)
            .map(str::to_string),
    };
    let plan = match plan_result {
        Ok(plan) => Some(parse_cursor_plan(&plan, current_usage.as_ref().unwrap_or(&Value::Null))),
        Err(error) => {
            warnings.push(format!("Cursor GetPlanInfo failed: {error}"));
            None
        },
    };
    let mut usage = current_usage.as_ref().map(parse_cursor_usage);
    let mut model_billed_usage = Vec::new();
    let mut cost_source = None;
    if let (Some(user_id), Some(start), Some(end)) = (
        value_i64(&me, "userId"),
        current_usage
            .as_ref()
            .and_then(|value| value_i64(value, "billingCycleStart")),
        current_usage
            .as_ref()
            .and_then(|value| value_i64(value, "billingCycleEnd")),
    ) {
        let request = json!({
            "teamId": 0,
            "userId": user_id,
            "startDate": start.to_string(),
            "endDate": end.to_string(),
        });
        match post_cursor_dashboard(
            client,
            &base,
            access_token,
            "GetAggregatedUsageEvents",
            request,
        )
        .await
        {
            Ok(aggregated) => {
                if let Some(usage) = usage.as_mut() {
                    usage.total_cost_cents = cursor_total_cost_cents(&aggregated);
                }
                model_billed_usage = parse_cursor_billed_usage(&aggregated);
                cost_source = Some("cursor_dashboard_aggregated_usage_events".to_string());
            },
            Err(error) => warnings.push(format!("Cursor GetAggregatedUsageEvents failed: {error}")),
        }
    }

    Ok(RefreshedAdminCursorSnapshot {
        email: identity.email.clone(),
        user_id: identity.user_id.clone(),
        snapshot: AdminCursorUpstreamSnapshot {
            reset_credits: None,
            identity,
            plan,
            usage,
            models,
            model_billed_usage,
            cost_source,
            warnings,
        },
    })
}

/// Fetch the same project and physical model catalog used by Antigravity's
/// Manager.  Keeping this in the account snapshot path means model discovery
/// is persisted in the shared control plane and `/v1/models` does not need to
/// perform an upstream request for every call.
async fn fetch_antigravity_snapshot(
    client: &reqwest::Client,
    access_token: &str,
) -> anyhow::Result<RefreshedAdminCursorSnapshot> {
    let user = fetch_google_userinfo(client, access_token).await?;
    let (project_id, subscription_tier, mut warnings) =
        match fetch_antigravity_project(client, access_token).await {
            Ok(value) => value,
            Err(error) => {
                (None, None, vec![format!("Antigravity project refresh failed: {error}")])
            },
        };

    let mut models = Vec::new();
    let mut last_error = None;
    let mut payload = project_id
        .as_deref()
        .map(|project| json!({"project": project}))
        .unwrap_or_else(|| json!({}));
    for endpoint in ANTIGRAVITY_MODELS_ENDPOINTS {
        let mut retried_without_project = false;
        loop {
            match post_antigravity_json(client, endpoint, access_token, &payload).await {
                Ok(value) => {
                    models = parse_antigravity_models(&value);
                    if models.is_empty() {
                        warnings.push("Antigravity returned an empty model catalog".to_string());
                    }
                    last_error = None;
                    break;
                },
                Err(error) => {
                    let status = snapshot_http_status(&error);
                    if status == Some(403)
                        && !retried_without_project
                        && payload.get("project").is_some()
                    {
                        payload = json!({});
                        retried_without_project = true;
                        continue;
                    }
                    last_error = Some(error);
                    if matches!(status, Some(429) | Some(500..=599)) {
                        break;
                    }
                    break;
                },
            }
        }
        if last_error.is_none() || !models.is_empty() {
            break;
        }
    }
    if let Some(error) = last_error {
        warnings.push(format!("Antigravity model catalog refresh failed: {error}"));
    }

    let identity = AdminCursorUpstreamIdentity {
        email: value_string(&user, "email"),
        user_id: value_string(&user, "id"),
        first_name: value_string(&user, "given_name"),
        last_name: value_string(&user, "family_name"),
        subscription_tier: subscription_tier.clone(),
    };
    Ok(RefreshedAdminCursorSnapshot {
        email: identity.email.clone(),
        user_id: identity.user_id.clone(),
        snapshot: AdminCursorUpstreamSnapshot {
            identity,
            plan: Some(AdminCursorUpstreamPlan {
                name: subscription_tier,
                ..Default::default()
            }),
            usage: None,
            models,
            model_billed_usage: Vec::new(),
            cost_source: None,
            warnings,
            reset_credits: None,
        },
    })
}

async fn fetch_google_userinfo(
    client: &reqwest::Client,
    access_token: &str,
) -> anyhow::Result<Value> {
    let response = client
        .get("https://www.googleapis.com/oauth2/v2/userinfo")
        .bearer_auth(access_token)
        .header("user-agent", ANTIGRAVITY_USER_AGENT)
        .send()
        .await
        .context("send Google userinfo request")?;
    let status = response.status();
    if !status.is_success() {
        return Err(SnapshotUpstreamStatus {
            provider: "Antigravity",
            status: status.as_u16(),
        }
        .into());
    }
    response
        .json()
        .await
        .context("decode Google userinfo response")
}

async fn fetch_antigravity_project(
    client: &reqwest::Client,
    access_token: &str,
) -> anyhow::Result<(Option<String>, Option<String>, Vec<String>)> {
    let body = json!({"metadata": {"ideType": "ANTIGRAVITY"}});
    let mut warnings = Vec::new();
    let mut last_error = None;
    for endpoint in ANTIGRAVITY_LOAD_PROJECT_ENDPOINTS {
        match post_antigravity_json(client, endpoint, access_token, &body).await {
            Ok(value) => {
                let project = value_string(&value, "cloudaicompanionProject")
                    .or_else(|| value_string(&value, "projectId"));
                let tier = value
                    .get("paidTier")
                    .and_then(|tier| {
                        value_string(tier, "name").or_else(|| value_string(tier, "id"))
                    })
                    .or_else(|| {
                        value.get("currentTier").and_then(|tier| {
                            value_string(tier, "name").or_else(|| value_string(tier, "id"))
                        })
                    });
                // Google may return the unavailable free Antigravity tier next
                // to an eligible paid Google AI tier. Once a paid tier is
                // selected, that unrelated capability warning must not mark
                // the account as unavailable.
                warnings.extend(antigravity_project_warnings(&value, tier.as_deref()));
                if project.is_none() && tier.is_none() && warnings.is_empty() {
                    warnings.push(
                        "Antigravity project response did not include a project or tier"
                            .to_string(),
                    );
                }
                return Ok((project, tier, warnings));
            },
            Err(error) => {
                let status = snapshot_http_status(&error);
                last_error = Some(error);
                if !matches!(status, Some(429) | Some(500..=599)) {
                    break;
                }
            },
        }
    }
    Err(last_error.unwrap_or_else(|| anyhow!("Antigravity project lookup failed")))
}

async fn post_antigravity_json(
    client: &reqwest::Client,
    endpoint: &str,
    access_token: &str,
    body: &Value,
) -> anyhow::Result<Value> {
    let response = client
        .post(endpoint)
        .bearer_auth(access_token)
        .header("user-agent", ANTIGRAVITY_USER_AGENT)
        .header("content-type", "application/json")
        .json(body)
        .send()
        .await
        .context("send Antigravity account request")?;
    let status = response.status();
    if !status.is_success() {
        return Err(SnapshotUpstreamStatus {
            provider: "Antigravity",
            status: status.as_u16(),
        }
        .into());
    }
    response
        .json()
        .await
        .context("decode Antigravity account response")
}

fn parse_antigravity_models(value: &Value) -> Vec<AdminCursorUpstreamModel> {
    value
        .get("models")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter_map(|(id, model)| {
            let model_id = id.strip_prefix("models/").unwrap_or(id).trim();
            if model_id.is_empty() {
                return None;
            }
            Some(AdminCursorUpstreamModel {
                model_id: model_id.to_string(),
                display_model_id: Some(model_id.to_string()),
                display_name: value_string(model, "displayName"),
                max_mode: None,
                aliases: Vec::new(),
                context_window: value_u64(model, "maxTokens"),
                max_completion_tokens: value_u64(model, "maxOutputTokens"),
            })
        })
        .collect()
}

fn antigravity_ineligible_tier_warnings(value: &Value) -> Vec<String> {
    value
        .get("ineligibleTiers")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|ineligible| {
            let tier_name = value_string(ineligible, "tierName")
                .or_else(|| value_string(ineligible, "tierId"))
                .unwrap_or_else(|| "unknown".to_string());
            let reason_code = value_string(ineligible, "reasonCode");
            let reason_message = value_string(ineligible, "reasonMessage");
            let reason = match (reason_code, reason_message) {
                (Some(code), Some(message)) => format!("{code} — {message}"),
                (Some(code), None) => code,
                (None, Some(message)) => message,
                (None, None) => "no reason provided".to_string(),
            };
            format!("Antigravity tier '{tier_name}' is unavailable: {reason}")
        })
        .collect()
}

fn antigravity_project_warnings(value: &Value, selected_tier: Option<&str>) -> Vec<String> {
    if selected_tier.is_some() { Vec::new() } else { antigravity_ineligible_tier_warnings(value) }
}

async fn fetch_grok_snapshot(
    client: &reqwest::Client,
    access_token: &str,
    credential: &AdminCursorAccountCredential,
) -> anyhow::Result<RefreshedAdminCursorSnapshot> {
    let base = crate::config::grok_base_url();
    let version = crate::config::grok_client_version();
    let user = get_grok(
        client,
        &format!("{}/user?include=subscription", base.trim_end_matches('/')),
        access_token,
        &version,
        None,
        None,
    )
    .await
    .context("fetch Grok identity")?;
    let user_id = value_string(&user, "userId")
        .ok_or_else(|| anyhow!("Grok identity response has no userId"))?;
    let email = value_string(&user, "email");
    let models_url = format!("{}/models", base.trim_end_matches('/'));
    let billing_url = format!("{}/billing?format=credits", base.trim_end_matches('/'));
    let models_call =
        get_grok(client, &models_url, access_token, &version, Some(&user_id), email.as_deref());
    let billing_call =
        get_grok(client, &billing_url, access_token, &version, Some(&user_id), email.as_deref());
    let resets_call = async {
        if !crate::grok_reset::grok_reset_status().await.is_available() {
            return Ok(None);
        }
        let reset_client = crate::grok_reset::GrokResetClient::new(credential)?;
        reset_client
            .inventory(access_token)
            .await
            .map(Some)
            .map_err(anyhow::Error::from)
    };
    let (models_result, billing_result, resets_result) =
        tokio::join!(models_call, billing_call, resets_call);
    let mut warnings = Vec::new();
    let reset_credits = match resets_result {
        Ok(credits) => credits,
        Err(error) => {
            warnings.push(format!("Grok reset-token inventory failed: {error}"));
            None
        },
    };
    let models = match models_result {
        Ok(value) => parse_grok_models(&value),
        Err(error) => {
            warnings.push(format!("Grok models refresh failed: {error}"));
            Vec::new()
        },
    };
    let usage = match billing_result {
        Ok(value) => Some(parse_grok_usage(&value)),
        Err(error) => {
            warnings.push(format!("Grok billing refresh failed: {error}"));
            None
        },
    };
    let subscription_tier = value_string(&user, "subscriptionTier");
    let identity = AdminCursorUpstreamIdentity {
        email: email.clone(),
        user_id: Some(user_id.clone()),
        first_name: value_string(&user, "firstName"),
        last_name: value_string(&user, "lastName"),
        subscription_tier: subscription_tier.clone(),
    };

    Ok(RefreshedAdminCursorSnapshot {
        email,
        user_id: Some(user_id),
        snapshot: AdminCursorUpstreamSnapshot {
            reset_credits,
            identity,
            plan: Some(AdminCursorUpstreamPlan {
                name: subscription_tier,
                ..AdminCursorUpstreamPlan::default()
            }),
            usage,
            models,
            model_billed_usage: Vec::new(),
            cost_source: Some("grok_billing_credits".to_string()),
            warnings,
        },
    })
}

async fn post_cursor_dashboard(
    client: &reqwest::Client,
    base: &str,
    access_token: &str,
    method: &str,
    body: Value,
) -> anyhow::Result<Value> {
    post_connect_json(
        client,
        format!("{}/aiserver.v1.DashboardService/{method}", base.trim_end_matches('/')),
        access_token,
        body,
    )
    .await
}

async fn post_cursor_agent(
    client: &reqwest::Client,
    base: &str,
    access_token: &str,
    method: &str,
    body: Value,
) -> anyhow::Result<Value> {
    post_connect_json(
        client,
        format!("{}/agent.v1.AgentService/{method}", base.trim_end_matches('/')),
        access_token,
        body,
    )
    .await
}

async fn post_connect_json(
    client: &reqwest::Client,
    url: String,
    access_token: &str,
    body: Value,
) -> anyhow::Result<Value> {
    let response = client
        .post(url)
        .bearer_auth(access_token)
        .header("content-type", "application/json")
        .header("connect-protocol-version", "1")
        .header("user-agent", CURSOR_CONNECT_USER_AGENT)
        .json(&body)
        .send()
        .await
        .context("send Cursor Connect request")?;
    let status = response.status();
    if !status.is_success() {
        return Err(SnapshotUpstreamStatus {
            provider: "Cursor",
            status: status.as_u16(),
        }
        .into());
    }
    response
        .json::<Value>()
        .await
        .context("decode Cursor Connect response")
}

async fn get_grok(
    client: &reqwest::Client,
    url: &str,
    access_token: &str,
    client_version: &str,
    user_id: Option<&str>,
    email: Option<&str>,
) -> anyhow::Result<Value> {
    let mut request = client
        .get(url)
        .bearer_auth(access_token)
        .header("X-XAI-Token-Auth", "xai-grok-cli")
        .header("x-grok-client-version", client_version)
        .header("x-grok-client-mode", "interactive")
        .header("x-grok-client-identifier", "grok-shell");
    if let Some(user_id) = user_id {
        request = request.header("x-userid", user_id);
    }
    if let Some(email) = email {
        request = request.header("x-email", email);
    }
    let response = request.send().await.context("send Grok account request")?;
    let status = response.status();
    if !status.is_success() {
        return Err(SnapshotUpstreamStatus {
            provider: "Grok",
            status: status.as_u16(),
        }
        .into());
    }
    response
        .json::<Value>()
        .await
        .context("decode Grok account response")
}

fn parse_cursor_plan(plan: &Value, current_usage: &Value) -> AdminCursorUpstreamPlan {
    let value = plan.get("planInfo").unwrap_or(plan);
    AdminCursorUpstreamPlan {
        name: value_string(value, "planName"),
        price_label: value_string(value, "price"),
        included_amount_cents: value_i64(value, "includedAmountCents"),
        billing_cycle_start_ms: value_i64(current_usage, "billingCycleStart"),
        billing_cycle_end_ms: value_i64(current_usage, "billingCycleEnd")
            .or_else(|| value_i64(value, "billingCycleEnd")),
    }
}

fn parse_cursor_usage(value: &Value) -> AdminCursorUpstreamUsage {
    let usage = value.get("planUsage").unwrap_or(&Value::Null);
    AdminCursorUpstreamUsage {
        total_percent_used: value_f64(usage, "totalPercentUsed"),
        auto_percent_used: value_f64(usage, "autoPercentUsed"),
        api_percent_used: value_f64(usage, "apiPercentUsed"),
        ..AdminCursorUpstreamUsage::default()
    }
}

fn parse_cursor_models(value: &Value) -> Vec<AdminCursorUpstreamModel> {
    value
        .get("models")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|model| {
            let model_id = value_string(model, "modelId")?;
            Some(AdminCursorUpstreamModel {
                model_id,
                display_model_id: value_string(model, "displayModelId"),
                display_name: value_string(model, "displayName")
                    .or_else(|| value_string(model, "displayNameShort")),
                max_mode: model.get("maxMode").and_then(Value::as_bool),
                aliases: model
                    .get("aliases")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect(),
                context_window: None,
                max_completion_tokens: None,
            })
        })
        .collect()
}

fn parse_cursor_billed_usage(value: &Value) -> Vec<AdminCursorModelBilledUsage> {
    let mut usage = value
        .get("aggregations")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|model| {
            Some(AdminCursorModelBilledUsage {
                model: value_string(model, "modelIntent")?,
                input_tokens: value_u64(model, "inputTokens").unwrap_or(0),
                output_tokens: value_u64(model, "outputTokens").unwrap_or(0),
                cache_write_tokens: value_u64(model, "cacheWriteTokens").unwrap_or(0),
                cache_read_tokens: value_u64(model, "cacheReadTokens").unwrap_or(0),
                total_cost_cents: value_f64(model, "totalCents").unwrap_or(0.0),
            })
        })
        .collect::<Vec<_>>();
    usage.sort_by(|left, right| {
        right
            .total_cost_cents
            .total_cmp(&left.total_cost_cents)
            .then_with(|| left.model.cmp(&right.model))
    });
    usage
}

fn cursor_total_cost_cents(value: &Value) -> Option<f64> {
    value_f64(value, "totalCents").or_else(|| value_f64(value, "totalCostCents"))
}

fn parse_grok_models(value: &Value) -> Vec<AdminCursorUpstreamModel> {
    value
        .get("data")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|model| {
            let model_id = value_string(model, "model")
                .or_else(|| value_string(model, "modelId"))
                .or_else(|| value_string(model, "id"))?;
            Some(AdminCursorUpstreamModel {
                model_id,
                display_model_id: value_string(model, "id"),
                display_name: value_string(model, "name"),
                max_mode: None,
                aliases: Vec::new(),
                context_window: value_u64(model, "contextWindow")
                    .or_else(|| value_u64(model, "context_window")),
                max_completion_tokens: value_u64(model, "maxCompletionTokens")
                    .or_else(|| value_u64(model, "max_completion_tokens")),
            })
        })
        .collect()
}

fn parse_grok_usage(value: &Value) -> AdminCursorUpstreamUsage {
    let config = value.get("config").unwrap_or(&Value::Null);
    let current_period = config.get("currentPeriod").unwrap_or(&Value::Null);
    AdminCursorUpstreamUsage {
        credit_usage_percent: value_f64(config, "creditUsagePercent"),
        included_limit_cents: nested_cent(config, "monthlyLimit"),
        included_used_cents: nested_cent(config, "used"),
        on_demand_cap_cents: nested_cent(config, "onDemandCap"),
        on_demand_used_cents: nested_cent(config, "onDemandUsed"),
        prepaid_balance_cents: nested_cent(config, "prepaidBalance"),
        period_start: value_string(current_period, "start")
            .or_else(|| value_string(config, "billingPeriodStart")),
        period_end: value_string(current_period, "end")
            .or_else(|| value_string(config, "billingPeriodEnd")),
        ..AdminCursorUpstreamUsage::default()
    }
}

fn nested_cent(value: &Value, field: &str) -> Option<i64> {
    value.get(field).and_then(|value| value_i64(value, "val"))
}

fn json_string(value: &Value, fields: &[&str]) -> Option<String> {
    fields.iter().find_map(|field| value_string(value, field))
}

fn value_string(value: &Value, field: &str) -> Option<String> {
    value
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn value_i64(value: &Value, field: &str) -> Option<i64> {
    let value = value.get(field)?;
    value
        .as_i64()
        .or_else(|| value.as_str()?.parse::<i64>().ok())
}

fn value_u64(value: &Value, field: &str) -> Option<u64> {
    let value = value.get(field)?;
    value
        .as_u64()
        .or_else(|| value.as_str()?.parse::<u64>().ok())
}

fn value_f64(value: &Value, field: &str) -> Option<f64> {
    let value = value.get(field)?;
    value
        .as_f64()
        .or_else(|| value.as_str()?.parse::<f64>().ok())
        .filter(|value| value.is_finite())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_authentication_error_is_structured_through_context() {
        let error = anyhow::Error::new(SnapshotUpstreamStatus {
            provider: "Grok",
            status: 401,
        })
        .context("fetch Grok identity");
        assert!(is_snapshot_authentication_error(&error));
        assert_eq!(snapshot_http_status(&error), Some(401));

        let forbidden = anyhow::Error::new(SnapshotUpstreamStatus {
            provider: "Grok",
            status: 403,
        });
        assert!(!is_snapshot_authentication_error(&forbidden));
        assert_eq!(snapshot_http_status(&forbidden), Some(403));
        let limited = anyhow::Error::new(SnapshotUpstreamStatus {
            provider: "Cursor",
            status: 429,
        })
        .context("allowance check");
        assert_eq!(snapshot_http_status(&limited), Some(429));
    }

    #[test]
    fn cursor_snapshot_parses_exact_provider_billed_costs() {
        let value = json!({
            "totalCents": 1.2345,
            "aggregations": [{
                "modelIntent": "claude-fable-5-1-thinking-max",
                "inputTokens": "12",
                "outputTokens": "3",
                "cacheWriteTokens": "4",
                "cacheReadTokens": "9",
                "totalCents": 1.2345
            }]
        });
        let rows = parse_cursor_billed_usage(&value);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].model, "claude-fable-5-1-thinking-max");
        assert_eq!(rows[0].cache_read_tokens, 9);
        assert_eq!(rows[0].total_cost_cents, 1.2345);
        assert_eq!(cursor_total_cost_cents(&value), Some(1.2345));
    }

    #[test]
    fn grok_snapshot_accepts_percentage_and_legacy_cent_fields() {
        let value = json!({
            "config": {
                "creditUsagePercent": 37.5,
                "monthlyLimit": {"val": 2000},
                "used": {"val": 750},
                "prepaidBalance": {"val": 125},
                "currentPeriod": {"start": "2026-09-01T00:00:00Z", "end": "2026-10-01T00:00:00Z"}
            }
        });
        let usage = parse_grok_usage(&value);
        assert_eq!(usage.credit_usage_percent, Some(37.5));
        assert_eq!(usage.included_limit_cents, Some(2000));
        assert_eq!(usage.prepaid_balance_cents, Some(125));
        assert_eq!(usage.period_end.as_deref(), Some("2026-10-01T00:00:00Z"));
    }

    #[test]
    fn antigravity_snapshot_preserves_ineligible_tier_reason() {
        let warnings = antigravity_ineligible_tier_warnings(&json!({
            "ineligibleTiers": [{
                "tierId": "free-tier",
                "tierName": "Antigravity",
                "reasonCode": "UNSUPPORTED_LOCATION",
                "reasonMessage": "Your current account is not eligible in this location."
            }]
        }));
        assert_eq!(warnings, vec![
            "Antigravity tier 'Antigravity' is unavailable: UNSUPPORTED_LOCATION — Your current \
             account is not eligible in this location."
        ]);
    }

    #[test]
    fn antigravity_paid_current_tier_suppresses_free_location_warning() {
        let value = json!({
            "currentTier": {"name": "Google AI Pro"},
            "ineligibleTiers": [{
                "tierName": "Antigravity",
                "reasonCode": "UNSUPPORTED_LOCATION"
            }]
        });
        let tier = value
            .get("currentTier")
            .and_then(|tier| value_string(tier, "name").or_else(|| value_string(tier, "id")));
        assert_eq!(antigravity_project_warnings(&value, tier.as_deref()), Vec::<String>::new());
    }
}

#[cfg(test)]
mod grok_bot_snapshot_tests {
    use axum::{Json, Router, http::HeaderMap, routing::post};

    use super::*;

    #[tokio::test]
    async fn bot_allowance_uses_sand_status_and_keeps_catalog_advisory() {
        async fn allowance(headers: HeaderMap) -> Json<Value> {
            assert_eq!(headers["x-cursor-client-type"], "sand");
            assert_eq!(headers["x-cursor-team-id"], "42");
            Json(
                json!({"usagePercent":100,"hasAvailableUsage":true,"hasNonZeroIncludedLimit":true,"onDemandSettings":{"eligible":true},"currentPeriodStart":"2026-09-01T00:00:00Z","nextResetTimestampUtc":"2026-09-08T00:00:00Z","grokPlanLabel":"SuperGrok Heavy"}),
            )
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new()
                    .route(
                        "/aiserver.v1.DashboardService/GetMe",
                        post(|| async {
                            Json(json!({"email":"fixture@example.test","userId":"42"}))
                        }),
                    )
                    .route("/aiserver.v1.DashboardService/GetSandUsageStatus", post(allowance))
                    .route(
                        "/agent.v1.AgentService/GetUsableModels",
                        post(|| async { axum::http::StatusCode::FORBIDDEN }),
                    ),
            )
            .await
            .unwrap();
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let result =
            fetch_grok_bot_snapshot_at(&client, "fixture", &json!({"selectedTeamId":"42"}), &base)
                .await
                .unwrap();
        assert_eq!(result.snapshot.identity.subscription_tier.as_deref(), Some("SuperGrok Heavy"));
        let usage = result.snapshot.usage.unwrap();
        assert_eq!(usage.total_percent_used, Some(100.0));
        assert_eq!(usage.has_available_usage, Some(true));
        assert_eq!(usage.has_non_zero_included_limit, Some(true));
        assert_eq!(usage.uses_pooled_enterprise_allowance, Some(false));
        assert_eq!(usage.on_demand_enabled, Some(false));
        assert_eq!(usage.period_end.as_deref(), Some("2026-09-08T00:00:00Z"));
        assert!(usage.total_cost_cents.is_none());
        assert!(!result.snapshot.warnings.is_empty());
        server.abort();
    }
}
