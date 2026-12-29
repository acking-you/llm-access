//! Merge auxiliary decisions into the original request while retaining
//! account/model pricing and unknown usage for every attempted call.
use std::collections::BTreeMap;

use axum::http::StatusCode;
use llm_access_core::{
    store::{
        AccountModelUsageRollupDelta, AuthenticatedKey, KeyUsageRollupDelta,
        RequestUsageAccounting, UsageRollupBatch,
    },
    usage::UsageEvent,
};
use serde_json::{json, Value};

use super::{
    super::{kiro_usage::kiro_usage_event_from_meta, ProviderUsageMetadata},
    AttemptUsage,
};

/// Add actual usage, or the existing local text estimate, after primary
/// adjustments.
pub(in crate::provider) fn add_response_usage(usage: &mut Value, calls: &[&AttemptUsage]) {
    for call in calls {
        if let Some(tokens) = call.tokens {
            for (name, count) in [
                ("input_tokens", tokens.uncached_input_tokens),
                ("cache_read_input_tokens", tokens.cache_read_input_tokens),
                ("cache_creation_input_tokens", tokens.cache_write_input_tokens),
                ("output_tokens", tokens.output_tokens),
            ] {
                usage[name] = json!(usage[name].as_u64().unwrap_or(0).saturating_add(count));
            }
            let ttl = &mut usage["cache_creation"]["ephemeral_5m_input_tokens"];
            *ttl = json!(ttl
                .as_u64()
                .unwrap_or(0)
                .saturating_add(tokens.cache_write_input_tokens));
        }
    }
}

pub(in crate::provider) fn add_record_usage(
    event: &mut UsageEvent,
    key: &AuthenticatedKey,
    billable_model_multipliers: &BTreeMap<String, f64>,
    calls: &[&AttemptUsage],
) -> anyhow::Result<()> {
    if calls.is_empty() {
        return Ok(());
    }
    let mut events = vec![event.clone()];
    for call in calls
        .iter()
        .filter(|call| call.upstream_called != Some(false))
    {
        let tokens = call.tokens.unwrap_or_default();
        let as_i64 = |tokens: u64| tokens.min(i64::MAX as u64) as i64;
        let mut auxiliary = UsageEvent {
            account_name: Some(call.account_name.clone()),
            account_group_id_at_event: call.account_group_id_at_event.clone(),
            route_strategy_at_event: Some(call.route_strategy_at_event),
            input_uncached_tokens: as_i64(
                tokens
                    .uncached_input_tokens
                    .saturating_add(tokens.cache_write_input_tokens),
            ),
            input_cached_tokens: as_i64(tokens.cache_read_input_tokens),
            output_tokens: as_i64(tokens.output_tokens),
            billable_tokens: as_i64(llm_access_core::store::compute_kiro_billable_tokens(
                Some(call.model.as_str()),
                tokens
                    .uncached_input_tokens
                    .saturating_add(tokens.cache_write_input_tokens),
                tokens.cache_read_input_tokens,
                tokens.output_tokens,
                billable_model_multipliers,
            )),
            credit_usage: call.credits.map(|credits| credits.to_string()),
            usage_missing: (call.tokens.is_none() || !call.usage_complete),
            credit_usage_missing: call.credits.is_none(),
            routing_diagnostics_json: (call.token_source == "upstream").then(|| {
                json!({"kiro_runtime_token_usage":{
                    "uncached_input_tokens":tokens.uncached_input_tokens,
                    "cache_read_input_tokens":tokens.cache_read_input_tokens,
                    "cache_write_input_tokens":tokens.cache_write_input_tokens,
                    "output_tokens":tokens.output_tokens,
                }})
                .to_string()
            }),
            ..kiro_usage_event_from_meta(
                key,
                None,
                &event.endpoint,
                Some(call.model.clone()),
                StatusCode::from_u16(call.status_code).unwrap_or(StatusCode::BAD_GATEWAY),
                &ProviderUsageMetadata::synthetic_request("POST", "/generateAssistantResponse"),
            )
        };
        // Attach this attempt's cache writes before aggregation. Updating a
        // combined model delta afterwards would erase earlier same-model
        // writes, or attribute them to another account.
        let mut accounts = AccountModelUsageRollupDelta::from_usage_event(&auxiliary)
            .into_iter()
            .collect::<Vec<_>>();
        for account in &mut accounts {
            account.cache_write_input_tokens = as_i64(tokens.cache_write_input_tokens);
        }
        let accounting = RequestUsageAccounting {
            key: KeyUsageRollupDelta::from_usage_event(&auxiliary)?,
            accounts,
        };
        let mut detail: Value = auxiliary
            .routing_diagnostics_json
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or_else(|| json!({}));
        detail["request_accounting"] = serde_json::to_value(accounting)?;
        auxiliary.routing_diagnostics_json = Some(detail.to_string());
        events.push(auxiliary);
    }
    let mut batch = UsageRollupBatch::from_usage_events(
        event.event_id.clone(),
        None,
        event.created_at_ms,
        &events,
    )?;
    let mut diagnostics: Value = event
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}));
    let delta = batch.deltas.pop().expect("source key accounting");
    anyhow::ensure!(batch.deltas.is_empty(), "classifier accounting crossed source keys");
    event.input_uncached_tokens = delta.input_uncached_tokens;
    event.input_cached_tokens = delta.input_cached_tokens;
    event.output_tokens = delta.output_tokens;
    event.billable_tokens = delta.billable_tokens;
    event.credit_usage = events
        .iter()
        .filter_map(|event| event.credit_usage.as_deref()?.parse::<f64>().ok())
        .reduce(|a, b| a + b)
        .map(|credits| credits.to_string());
    event.usage_missing |= calls
        .iter()
        .any(|call| call.tokens.is_none() || !call.usage_complete);
    event.credit_usage_missing |= calls.iter().any(|call| call.credits.is_none());
    diagnostics["request_accounting"] = serde_json::to_value(RequestUsageAccounting {
        key: delta,
        accounts: batch.account_model_deltas,
    })?;
    event.routing_diagnostics_json = Some(diagnostics.to_string());
    Ok(())
}
