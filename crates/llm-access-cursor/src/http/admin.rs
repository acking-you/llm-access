//! Cursor account-pool and dashboard-usage APIs for the llm-access console.

use axum::{extract::State, Json};
use llm_access_cursor_protocol::{
    monitor::AccountUsageState,
    providers::cursor::{auth::list_cursor_accounts, usage::fetch_account_usage_state},
};
use serde::Serialize;

use crate::AppState;

/// Redacted Cursor account row for the operator console.
#[derive(Debug, Clone, Serialize)]
pub struct CursorAccountView {
    /// Stable account id.
    pub id: String,
    /// Optional operator label.
    pub label: Option<String>,
    /// Email when the access JWT carries one.
    pub email: Option<String>,
    /// Whether this account is the active compatibility credential.
    pub active: bool,
    /// Credential source (`cli-auth.json`, `environment`, …).
    pub source: String,
}

/// `GET /admin/cursor-gateway/accounts`.
pub async fn accounts(State(_state): State<AppState>) -> Json<serde_json::Value> {
    let accounts = tokio::task::spawn_blocking(|| list_cursor_accounts().unwrap_or_default())
        .await
        .unwrap_or_default();
    let views: Vec<CursorAccountView> = accounts
        .into_iter()
        .map(|profile| CursorAccountView {
            id: profile.id,
            label: profile.label,
            email: profile.auth.email.clone(),
            active: profile.active,
            source: profile.auth.source,
        })
        .collect();
    Json(serde_json::json!({
        "object": "list",
        "accounts": views,
        "count": views.len(),
    }))
}

/// `GET /admin/cursor-gateway/usage`.
pub async fn usage(State(_state): State<AppState>) -> Json<serde_json::Value> {
    let state = tokio::task::spawn_blocking(fetch_account_usage_state)
        .await
        .unwrap_or(AccountUsageState::Failed("usage fetch cancelled".into()));
    Json(usage_state_json(&state))
}

fn usage_state_json(state: &AccountUsageState) -> serde_json::Value {
    match state {
        AccountUsageState::Unknown => serde_json::json!({"status": "unknown"}),
        AccountUsageState::MissingAuth => serde_json::json!({"status": "missing_auth"}),
        AccountUsageState::Failed(error) => {
            serde_json::json!({"status": "failed", "error": error})
        },
        AccountUsageState::Ready(snapshot) => serde_json::json!({
            "status": "ready",
            "email": snapshot.email,
            "membership": snapshot.membership,
            "auto_percent": snapshot.auto_percent,
            "api_percent": snapshot.api_percent,
            "total_percent": snapshot.total_percent,
            "plan_used_usd": snapshot.plan_used_usd,
            "plan_limit_usd": snapshot.plan_limit_usd,
            "on_demand_used_usd": snapshot.on_demand_used_usd,
            "on_demand_limit_usd": snapshot.on_demand_limit_usd,
            "total_cost_usd": snapshot.total_cost_usd,
            "usage_event_count": snapshot.usage_event_count,
            "header": snapshot.header_line(),
        }),
    }
}
