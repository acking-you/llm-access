//! Administrative identity, allowance, catalog, and billed-usage snapshots.
//!
//! These calls run only on explicit operator refreshes or the low-frequency
//! background maintenance loop. The durable control plane stores the
//! last-good result so account list rendering never performs an upstream N+1
//! request and transient failures do not erase useful state.

use std::time::Duration;

use anyhow::{Context, anyhow};
use llm_access_core::store::{
    ManagedAccountCredential, ManagedAccountIdentity, ManagedAccountModel, ManagedAccountPlan,
    ManagedAccountProvider, ManagedAccountSnapshot, ManagedAccountUsage, ManagedModelBilledUsage,
};
use serde_json::{Value, json};

const CURSOR_CONNECT_USER_AGENT: &str = "connect-es/1.6.1";
use llm_access_managed_protocol::account_snapshot::SnapshotUpstreamStatus;
pub use llm_access_managed_protocol::account_snapshot::{
    RefreshedManagedAccountSnapshot, is_snapshot_authentication_error, snapshot_http_status,
};

/// Query the upstream APIs owned by the credential's provider.
pub async fn fetch_snapshot(
    credential: &ManagedAccountCredential,
) -> anyhow::Result<RefreshedManagedAccountSnapshot> {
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
        ManagedAccountProvider::Cursor => fetch_cursor_snapshot(&client, &access_token).await,
        ManagedAccountProvider::Grok => {
            fetch_grok_snapshot(&client, &access_token, credential).await
        },
        ManagedAccountProvider::GrokBot => {
            fetch_grok_bot_snapshot(&client, &access_token, &auth).await
        },
        _ => anyhow::bail!("account provider is outside the Cursor/Grok scope"),
    }
}

async fn fetch_grok_bot_snapshot(
    client: &reqwest::Client,
    token: &str,
    auth: &Value,
) -> anyhow::Result<RefreshedManagedAccountSnapshot> {
    fetch_grok_bot_snapshot_at(client, token, auth, &crate::config::cursor_auth_base_url()).await
}

async fn fetch_grok_bot_snapshot_at(
    client: &reqwest::Client,
    token: &str,
    auth: &Value,
    base: &str,
) -> anyhow::Result<RefreshedManagedAccountSnapshot> {
    let call = |service: &'static str, method: &'static str, body: Value| {
        let mut request = client
            .post(format!("{}/{service}/{method}", base.trim_end_matches('/')))
            .bearer_auth(token)
            .header("connect-protocol-version", "1")
            .header("x-cursor-client-type", "sand")
            .header("x-cursor-client-version", crate::providers::grok_bot::CLIENT_VERSION)
            .header("x-cursor-client-os", std::env::consts::OS)
            .header("x-cursor-checksum", crate::providers::grok_bot::request_checksum(token))
            .header("x-request-id", uuid::Uuid::new_v4().to_string())
            .header("user-agent", CURSOR_CONNECT_USER_AGENT)
            .header("x-sand-box-namespace", "prod")
            .header("x-ghost-mode", "true")
            .json(&body);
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
        call("aiserver.v1.DashboardService", "GetMe", json!({})),
        call("aiserver.v1.DashboardService", "GetSandUsageStatus", json!({})),
        // Grok Bot 0.57.1 desktop: fetchAvailableModels, USER_AVAILABLE = 1.
        // AgentService/GetUsableModels advertises Cursor Agent slugs instead.
        call(
            "aiserver.v1.AiService",
            "AvailableModels",
            json!({
                "useModelParameters": true, "scope": 1,
            })
        )
    );
    let me = me.context("fetch Grok Bot identity")?;
    let status = status.context("fetch Grok Bot allowance")?;
    let mut warnings = Vec::new();
    let models = match models {
        Ok(value) => parse_grok_bot_models(&value),
        Err(_) => {
            warnings.push(
                "Grok Bot model catalog is unavailable; explicit model ids remain accepted for \
                 upstream validation"
                    .into(),
            );
            Vec::new()
        },
    };
    let identity = ManagedAccountIdentity {
        email: value_string(&me, "email"),
        user_id: value_string(&me, "userId")
            .or_else(|| value_i64(&me, "userId").map(|v| v.to_string())),
        first_name: value_string(&me, "firstName"),
        last_name: value_string(&me, "lastName"),
        subscription_tier: value_string(&status, "grokPlanLabel")
            .or_else(|| value_string(&status, "includedUsageSuperGrokPlan")),
    };
    Ok(RefreshedManagedAccountSnapshot {
        email: identity.email.clone(),
        user_id: identity.user_id.clone(),
        snapshot: ManagedAccountSnapshot {
            reset_credits: None,
            identity,
            plan: None,
            usage: Some(ManagedAccountUsage {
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
) -> anyhow::Result<RefreshedManagedAccountSnapshot> {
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
    let identity = ManagedAccountIdentity {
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
    let mut usage = current_usage.as_ref().map(parse_usage_provenance);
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

    Ok(RefreshedManagedAccountSnapshot {
        email: identity.email.clone(),
        user_id: identity.user_id.clone(),
        snapshot: ManagedAccountSnapshot {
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

async fn fetch_grok_snapshot(
    client: &reqwest::Client,
    access_token: &str,
    credential: &ManagedAccountCredential,
) -> anyhow::Result<RefreshedManagedAccountSnapshot> {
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
    let resets_call = async {
        if !crate::grok_reset::grok_reset_status().await.is_available() {
            return Ok(None);
        }
        crate::grok_reset::GrokResetClient::new(credential)?
            .inventory(access_token)
            .await
            .map(Some)
            .map_err(anyhow::Error::from)
    };
    let (snapshot, resets) = tokio::join!(
        fetch_grok_snapshot_at(client, access_token, &base, &version, &user),
        resets_call
    );
    let mut refreshed = snapshot?;
    match resets {
        Ok(credits) => refreshed.snapshot.reset_credits = credits,
        Err(error) => refreshed
            .snapshot
            .warnings
            .push(format!("Grok reset-token inventory failed: {error}")),
    }
    Ok(refreshed)
}

async fn fetch_grok_snapshot_at(
    client: &reqwest::Client,
    access_token: &str,
    base: &str,
    version: &str,
    user: &Value,
) -> anyhow::Result<RefreshedManagedAccountSnapshot> {
    let user_id = value_string(user, "userId")
        .ok_or_else(|| anyhow!("Grok identity response has no userId"))?;
    let email = value_string(user, "email");
    let models_url = format!("{}/models", base.trim_end_matches('/'));
    let billing_url = format!("{}/billing?format=credits", base.trim_end_matches('/'));
    let settings_url = format!("{}/settings", base.trim_end_matches('/'));
    let models_call =
        get_grok(client, &models_url, access_token, version, Some(&user_id), email.as_deref());
    let billing_call =
        get_grok(client, &billing_url, access_token, version, Some(&user_id), email.as_deref());
    let settings_call =
        get_grok(client, &settings_url, access_token, version, Some(&user_id), email.as_deref());
    let (models_result, billing_result, settings_result) =
        tokio::join!(models_call, billing_call, settings_call);
    let mut warnings = Vec::new();
    // Keep the identity's provider enum separate from the public plan name.
    // In particular, Grok's SuperGrokPro enum denotes SuperGrok Heavy.
    let plan_name = match settings_result {
        Ok(settings) => value_string(&settings, "subscription_tier_display"),
        Err(error) => {
            warnings.push(format!("Grok subscription display refresh failed: {error}"));
            None
        },
    };
    let subscription_tier_raw = value_string(user, "subscriptionTier");
    let plan_name = plan_name.or_else(|| {
        subscription_tier_raw
            .as_deref()
            .and_then(grok_public_plan_name)
            .map(str::to_string)
    });
    let models = match models_result {
        Ok(value) => parse_grok_models(&value),
        Err(error) => {
            warnings.push(format!("Grok models refresh failed: {error}"));
            Vec::new()
        },
    };
    let usage = match billing_result.and_then(|value| parse_grok_usage(&value)) {
        Ok(usage) => Some(usage),
        Err(error) => {
            warnings.push(format!("Grok billing refresh failed: {error}"));
            None
        },
    };
    let subscription_tier = subscription_tier_raw;
    let identity = ManagedAccountIdentity {
        email: email.clone(),
        user_id: Some(user_id.clone()),
        first_name: value_string(user, "firstName"),
        last_name: value_string(user, "lastName"),
        subscription_tier: subscription_tier.clone(),
    };

    Ok(RefreshedManagedAccountSnapshot {
        email,
        user_id: Some(user_id),
        snapshot: ManagedAccountSnapshot {
            reset_credits: None,
            identity,
            plan: Some(ManagedAccountPlan {
                name: plan_name,
                ..ManagedAccountPlan::default()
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

fn parse_cursor_plan(plan: &Value, current_usage: &Value) -> ManagedAccountPlan {
    let value = plan.get("planInfo").unwrap_or(plan);
    ManagedAccountPlan {
        name: value_string(value, "planName"),
        price_label: value_string(value, "price"),
        included_amount_cents: value_i64(value, "includedAmountCents"),
        billing_cycle_start_ms: value_i64(current_usage, "billingCycleStart"),
        billing_cycle_end_ms: value_i64(current_usage, "billingCycleEnd")
            .or_else(|| value_i64(value, "billingCycleEnd")),
    }
}

fn parse_usage_provenance(value: &Value) -> ManagedAccountUsage {
    let usage = value.get("planUsage").unwrap_or(&Value::Null);
    ManagedAccountUsage {
        total_percent_used: value_f64(usage, "totalPercentUsed"),
        auto_percent_used: value_f64(usage, "autoPercentUsed"),
        api_percent_used: value_f64(usage, "apiPercentUsed"),
        ..ManagedAccountUsage::default()
    }
}

fn parse_cursor_models(value: &Value) -> Vec<ManagedAccountModel> {
    value
        .get("models")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|model| {
            let model_id = value_string(model, "modelId")?;
            Some(ManagedAccountModel {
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
                quota: None,
            })
        })
        .collect()
}

/// AvailableModels exposes parameterized model names, not AgentService slugs.
/// Keep the request id (`name`), never the internal `serverModelName` or a
/// display label. Parameters are supplied separately through `grok_bot`.
fn parse_grok_bot_models(value: &Value) -> Vec<ManagedAccountModel> {
    value
        .get("models")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|model| {
            let model_id = value_string(model, "name")?;
            crate::providers::grok_bot::request::valid_model(&model_id).then(|| {
                ManagedAccountModel {
                    model_id,
                    display_model_id: None,
                    display_name: value_string(model, "clientDisplayName"),
                    max_mode: None,
                    aliases: model
                        .get("idAliases")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect(),
                    context_window: value_u64(model, "contextTokenLimit"),
                    max_completion_tokens: None,
                    quota: None,
                }
            })
        })
        .collect()
}

fn parse_cursor_billed_usage(value: &Value) -> Vec<ManagedModelBilledUsage> {
    let mut usage = value
        .get("aggregations")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|model| {
            Some(ManagedModelBilledUsage {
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

fn parse_grok_models(value: &Value) -> Vec<ManagedAccountModel> {
    value
        .get("data")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|model| {
            let model_id = value_string(model, "model")
                .or_else(|| value_string(model, "modelId"))
                .or_else(|| value_string(model, "id"))?;
            Some(ManagedAccountModel {
                model_id,
                display_model_id: value_string(model, "id"),
                display_name: value_string(model, "name"),
                max_mode: None,
                aliases: Vec::new(),
                context_window: value_u64(model, "contextWindow")
                    .or_else(|| value_u64(model, "context_window")),
                max_completion_tokens: value_u64(model, "maxCompletionTokens")
                    .or_else(|| value_u64(model, "max_completion_tokens")),
                quota: None,
            })
        })
        .collect()
}

/// Public subscription name for one Grok `/user` `subscriptionTier` enum.
///
/// Grok's identity endpoint reports an internal enum, while `/settings`
/// reports the customer-facing name. `SuperGrokPro` in particular denotes
/// SuperGrok Heavy, so the enum must never be shown as the plan name.
pub fn grok_public_plan_name(subscription_tier: &str) -> Option<&'static str> {
    match subscription_tier {
        "GrokPro" => Some("SuperGrok"),
        "SuperGrokPro" => Some("SuperGrok Heavy"),
        "SuperGrokLite" => Some("SuperGrok Lite"),
        "SuperGrokPlus" => Some("SuperGrok Plus"),
        "XPremiumPlus" => Some("X Premium+"),
        "XPremium" => Some("X Premium"),
        "XBasic" => Some("X Basic"),
        _ => None,
    }
}

fn parse_grok_usage(value: &Value) -> anyhow::Result<ManagedAccountUsage> {
    let config = value
        .get("config")
        .filter(|config| config.is_object())
        .context("Grok billing response has no config object")?;
    let current_period = config.get("currentPeriod").unwrap_or(&Value::Null);
    Ok(ManagedAccountUsage {
        credit_usage_percent: grok_credit_usage_percent(config)?,
        included_limit_cents: nested_cent(config, "monthlyLimit"),
        included_used_cents: nested_cent(config, "used"),
        on_demand_cap_cents: nested_cent(config, "onDemandCap"),
        on_demand_used_cents: nested_cent(config, "onDemandUsed"),
        prepaid_balance_cents: nested_cent(config, "prepaidBalance"),
        period_start: value_string(current_period, "start")
            .or_else(|| value_string(config, "billingPeriodStart")),
        period_end: value_string(current_period, "end")
            .or_else(|| value_string(config, "billingPeriodEnd")),
        period_type: value_string(current_period, "type"),
        ..ManagedAccountUsage::default()
    })
}

/// Resolve Grok Build used-percent the same way grok-build's `/usage` path
/// does.
///
/// `GET /billing?format=credits` is `GetGrokCreditsConfig`. Proto3 JSON omits a
/// zero `creditUsagePercent`, so a live weekly window without that field is 0%
/// used, not "unknown". `productUsage` for `PRODUCT_GROK_BUILD` and the legacy
/// `used`/`monthlyLimit` cents pair are the documented fallbacks.
fn grok_credit_usage_percent(config: &Value) -> anyhow::Result<Option<f64>> {
    if config
        .get("creditUsagePercent")
        .is_some_and(|value| !value.is_null())
    {
        return value_f64(config, "creditUsagePercent")
            .filter(|value| *value >= 0.0)
            .map(Some)
            .ok_or_else(|| anyhow!("Grok billing response has an invalid creditUsagePercent"));
    }
    if let Some(percent) = grok_build_product_usage_percent(config) {
        return Ok(Some(percent));
    }
    match (nested_cent(config, "monthlyLimit"), nested_cent(config, "used")) {
        (Some(limit), Some(used)) if limit > 0 => {
            return Ok(Some(((used as f64) / (limit as f64) * 100.0).min(100.0)));
        },
        _ => {},
    }
    let has_period = current_period_object(config).is_some()
        || value_string(config, "billingPeriodStart").is_some()
        || value_string(config, "billingPeriodEnd").is_some();
    Ok(has_period.then_some(0.0))
}

fn current_period_object(config: &Value) -> Option<&Value> {
    config
        .get("currentPeriod")
        .filter(|value| value.is_object())
}

fn grok_build_product_usage_percent(config: &Value) -> Option<f64> {
    config
        .get("productUsage")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .find(|row| row.get("product").and_then(Value::as_str) == Some("PRODUCT_GROK_BUILD"))
        .and_then(|row| value_f64(row, "usagePercent"))
        .filter(|value| *value >= 0.0)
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
        let usage = parse_grok_usage(&value).unwrap();
        assert_eq!(usage.credit_usage_percent, Some(37.5));
        assert_eq!(usage.included_limit_cents, Some(2000));
        assert_eq!(usage.prepaid_balance_cents, Some(125));
        assert_eq!(usage.period_end.as_deref(), Some("2026-10-01T00:00:00Z"));
    }

    #[test]
    fn grok_omitted_weekly_percent_is_proto3_zero_and_invalid_billing_is_rejected() {
        let value = json!({"config": {
            "currentPeriod": {"type":"USAGE_PERIOD_TYPE_WEEKLY", "start":"2026-09-13T17:33:23Z", "end":"2026-09-20T17:33:23Z"},
            "onDemandCap":{"val":0}, "onDemandUsed":{"val":0},
            "prepaidBalance":{"val":0}, "isUnifiedBillingUser":true
        }});
        let usage = parse_grok_usage(&value).unwrap();
        assert_eq!(usage.credit_usage_percent, Some(0.0));
        assert_eq!(usage.period_type.as_deref(), Some("USAGE_PERIOD_TYPE_WEEKLY"));
        assert_eq!(usage.included_limit_cents, None);
        assert_eq!(usage.prepaid_balance_cents, Some(0));
        assert_eq!(usage.period_end.as_deref(), Some("2026-09-20T17:33:23Z"));
        let empty = parse_grok_usage(&json!({"config":{}})).unwrap();
        assert_eq!(empty.credit_usage_percent, None);
        for percent in [json!(0), json!(100), json!(120), json!("37.5")] {
            let parsed =
                parse_grok_usage(&json!({"config":{"creditUsagePercent":percent}})).unwrap();
            assert!(parsed.credit_usage_percent.is_some());
        }
        for invalid in [
            json!({}),
            json!({"config":null}),
            json!({"config":[]}),
            json!({"config":{"creditUsagePercent":-1}}),
            json!({"config":{"creditUsagePercent":"NaN"}}),
            json!({"config":{"creditUsagePercent":false}}),
        ] {
            assert!(parse_grok_usage(&invalid).is_err(), "accepted {invalid}");
        }
    }

    #[test]
    fn grok_usage_prefers_explicit_percent_then_product_usage_then_legacy_cents() {
        let from_product = parse_grok_usage(&json!({
            "config": {
                "productUsage": [
                    {"product": "PRODUCT_OTHER", "usagePercent": 9.0},
                    {"product": "PRODUCT_GROK_BUILD", "usagePercent": 61.2}
                ],
                "monthlyLimit": {"val": 1000},
                "used": {"val": 250}
            }
        }))
        .unwrap();
        assert_eq!(from_product.credit_usage_percent, Some(61.2));
        let from_cents = parse_grok_usage(&json!({
            "config": {"monthlyLimit": {"val": 1000}, "used": {"val": 250}}
        }))
        .unwrap();
        assert_eq!(from_cents.credit_usage_percent, Some(25.0));
        let preferred = parse_grok_usage(&json!({
            "config": {
                "creditUsagePercent": 4.0,
                "productUsage": [{"product": "PRODUCT_GROK_BUILD", "usagePercent": 61.2}],
                "monthlyLimit": {"val": 1000},
                "used": {"val": 250}
            }
        }))
        .unwrap();
        assert_eq!(preferred.credit_usage_percent, Some(4.0));
        let zero_limit = parse_grok_usage(&json!({
            "config": {"monthlyLimit": {"val": 0}, "used": {"val": 26}}
        }))
        .unwrap();
        assert_eq!(zero_limit.credit_usage_percent, None);
    }

    async fn grok_metadata_fixture(
        settings_status: axum::http::StatusCode,
        billing_status: axum::http::StatusCode,
        billing: Value,
    ) -> RefreshedManagedAccountSnapshot {
        use axum::{Json, Router, http::HeaderMap, routing::get};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, Router::new()
                .route("/user", get(|| async {
                    Json(json!({"userId":"fixture-user", "email":"fixture@example.test", "subscriptionTier":"SuperGrokPro"}))
                }))
                .route("/models", get(|| async { Json(json!({"models":[]})) }))
                .route("/settings", get(move |headers: HeaderMap| async move {
                    assert_eq!(headers["authorization"], "Bearer fixture-token");
                    assert_eq!(headers["x-userid"], "fixture-user");
                    assert_eq!(headers["x-email"], "fixture@example.test");
                    assert_eq!(headers["x-xai-token-auth"], "xai-grok-cli");
                    (settings_status, Json(json!({"subscription_tier_display":"SuperGrok Heavy"})))
                }))
                .route("/billing", get(move |uri: axum::http::Uri| {
                    let billing = billing.clone();
                    async move {
                        assert_eq!(uri.query(), Some("format=credits"));
                        (billing_status, Json(billing))
                    }
                }))
            ).await.unwrap();
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let user = get_grok(
            &client,
            &format!("{base}/user?include=subscription"),
            "fixture-token",
            "fixture-version",
            None,
            None,
        )
        .await
        .unwrap();
        let result =
            fetch_grok_snapshot_at(&client, "fixture-token", &base, "fixture-version", &user)
                .await
                .unwrap();
        server.abort();
        result
    }

    #[tokio::test]
    async fn grok_snapshot_uses_public_plan_name_without_inventing_allowance() {
        let result = grok_metadata_fixture(
            axum::http::StatusCode::OK,
            axum::http::StatusCode::OK,
            json!({"config":{"currentPeriod":{"end":"2026-09-20T17:33:23Z"}}}),
        )
        .await;
        assert_eq!(result.snapshot.identity.subscription_tier.as_deref(), Some("SuperGrokPro"));
        assert_eq!(result.snapshot.plan.unwrap().name.as_deref(), Some("SuperGrok Heavy"));
        assert_eq!(result.snapshot.usage.unwrap().credit_usage_percent, Some(0.0));
        assert!(result.snapshot.warnings.is_empty());
    }

    #[tokio::test]
    async fn grok_plan_name_falls_back_to_the_public_name_for_the_identity_enum() {
        // /settings failing must not surface SuperGrokPro as the plan name.
        let result = grok_metadata_fixture(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            axum::http::StatusCode::OK,
            json!({"config": {"creditUsagePercent": 4.0}}),
        )
        .await;
        assert_eq!(result.snapshot.identity.subscription_tier.as_deref(), Some("SuperGrokPro"));
        assert_eq!(result.snapshot.plan.unwrap().name.as_deref(), Some("SuperGrok Heavy"));
        assert_eq!(result.snapshot.warnings.len(), 1);
        assert_eq!(grok_public_plan_name("GrokPro"), Some("SuperGrok"));
        assert_eq!(grok_public_plan_name("XPremiumPlus"), Some("X Premium+"));
        assert_eq!(grok_public_plan_name("FutureTier"), None);
    }

    #[tokio::test]
    async fn grok_partial_http_failures_remain_visible_in_snapshot() {
        let result = grok_metadata_fixture(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            axum::http::StatusCode::BAD_GATEWAY,
            json!({}),
        )
        .await;
        assert_eq!(result.snapshot.identity.subscription_tier.as_deref(), Some("SuperGrokPro"));
        // The display name is unavailable, but the known enum still maps to the
        // public name rather than leaking SuperGrokPro to operators.
        assert_eq!(result.snapshot.plan.unwrap().name.as_deref(), Some("SuperGrok Heavy"));
        assert!(result.snapshot.usage.is_none());
        assert_eq!(result.snapshot.warnings.len(), 2);
    }

    #[tokio::test]
    async fn grok_malformed_successful_billing_is_a_partial_failure() {
        let result = grok_metadata_fixture(
            axum::http::StatusCode::OK,
            axum::http::StatusCode::OK,
            json!({"error":"unavailable"}),
        )
        .await;
        assert!(result.snapshot.usage.is_none());
        assert!(result.snapshot.warnings[0].contains("no config object"));
    }

    #[tokio::test]
    async fn bot_allowance_uses_sand_status_and_keeps_catalog_advisory() {
        use axum::{Json, Router, http::HeaderMap, routing::post};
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
                        "/aiserver.v1.AiService/AvailableModels",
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

    #[tokio::test]
    async fn bot_catalog_uses_parameterized_available_models() {
        use axum::{Json, Router, http::HeaderMap, routing::post};
        async fn models(headers: HeaderMap, Json(body): Json<Value>) -> Json<Value> {
            assert_eq!(headers["x-cursor-client-type"], "sand");
            assert_eq!(headers["x-cursor-client-version"], "0.57.1");
            assert_eq!(body, json!({"useModelParameters":true,"scope":1}));
            Json(json!({"models":[{
                "name":"grok-4.6", "clientDisplayName":"Grok 4.6",
                "serverModelName":"internal-serving-model",
                "idAliases":["grok-latest"], "contextTokenLimit":256000,
                "supportsMaxMode":true,
                "variants":[{"parameterValues":[{"id":"effort","value":"high"}]}]
            }]}))
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new()
                    .route(
                        "/aiserver.v1.DashboardService/GetMe",
                        post(|| async { Json(json!({"email":"fixture@example.test"})) }),
                    )
                    .route(
                        "/aiserver.v1.DashboardService/GetSandUsageStatus",
                        post(|| async { Json(json!({"usagePercent":0})) }),
                    )
                    .route("/aiserver.v1.AiService/AvailableModels", post(models)),
            )
            .await
            .unwrap();
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let result = fetch_grok_bot_snapshot_at(&client, "fixture", &json!({}), &base)
            .await
            .unwrap();
        let catalog = result.snapshot.models;
        assert_eq!(catalog.len(), 1);
        assert_eq!(catalog[0].model_id, "grok-4.6");
        assert_eq!(catalog[0].display_name.as_deref(), Some("Grok 4.6"));
        assert_eq!(catalog[0].aliases, ["grok-latest"]);
        assert_eq!(catalog[0].context_window, Some(256000));
        assert_eq!(catalog[0].max_mode, None);
        assert!(result.snapshot.warnings.is_empty());
        server.abort();
    }
}
