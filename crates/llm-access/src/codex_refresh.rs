//! Codex OAuth refresh helpers for the standalone provider runtime.

use anyhow::{anyhow, bail, Context};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use chrono::{DateTime, Utc};
use llm_access_core::store::{
    is_terminal_codex_auth_error, ProviderCodexAuthUpdate, ProviderCodexRoute, ProviderProxyConfig,
    ProviderRouteStore, KEY_STATUS_ACTIVE, KEY_STATUS_DISABLED,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

const REFRESH_TOKEN_URL: &str = "https://auth.openai.com/oauth/token";
use llm_access_core::store::CODEX_OAUTH_CLIENT_ID as CODEX_CLIENT_ID;

#[derive(Debug, Clone)]
pub(crate) struct CodexCallContext {
    pub access_token: String,
    pub account_id: Option<String>,
    pub is_fedramp_account: bool,
    principal_id: Option<String>,
}

impl CodexCallContext {
    pub(crate) fn file_owner(&self, account_name: &str) -> llm_access_core::store::CodexFileOwner {
        llm_access_core::store::CodexFileOwner {
            account_name: account_name.to_owned(),
            account_id: self.account_id.clone(),
            principal_id: self.principal_id.clone(),
        }
    }
}

#[derive(Debug, Clone)]
struct CodexAuthParts {
    access_token: String,
    refresh_token: Option<String>,
    id_token: Option<String>,
    account_id: Option<String>,
    principal_id: Option<String>,
}

#[derive(Serialize)]
struct RefreshRequest<'a> {
    client_id: &'static str,
    grant_type: &'static str,
    refresh_token: &'a str,
}

#[derive(Deserialize)]
struct RefreshResponse {
    access_token: Option<String>,
    refresh_token: Option<String>,
    id_token: Option<String>,
}

pub(crate) async fn ensure_context_for_route(
    route: &ProviderCodexRoute,
    store: &dyn ProviderRouteStore,
    force_refresh: bool,
) -> anyhow::Result<CodexCallContext> {
    let initial = parse_auth_parts_allow_missing_access(&route.auth_json)?;
    if !force_refresh
        && !initial.access_token.is_empty()
        && !access_token_is_expired(&initial.access_token)
    {
        return Ok(initial.into_context());
    }

    let refresh_lock =
        llm_access_support::refresh_lock::account_refresh_lock("codex", &route.account_name)?;
    let _guard = refresh_lock.lock().await;
    if let Some(cache) = llm_access_store::local_dispatch_cache::LocalDispatchCache::live() {
        if let Ok(Some(row)) = cache
            .reload_account_auth(llm_access_core::store::PROVIDER_CODEX, &route.account_name)
            .await
        {
            cache.apply_token_update(llm_access_store::local_dispatch_cache::TokenApply {
                provider: llm_access_core::store::PROVIDER_CODEX,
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
    let latest_route = store
        .resolve_codex_account_route(&route.account_name)
        .await?
        .ok_or_else(|| {
            anyhow!("active Codex account `{}` is not configured", route.account_name)
        })?;
    let latest = parse_auth_parts_allow_missing_access(&latest_route.auth_json)?;
    let latest_access_token_is_expired =
        latest.access_token.is_empty() || access_token_is_expired(&latest.access_token);
    if !force_refresh && !latest_access_token_is_expired {
        return Ok(latest.into_context());
    }
    if force_refresh && auth_parts_changed(&initial, &latest) && !latest_access_token_is_expired {
        return Ok(latest.into_context());
    }
    if !latest_route.auth_refresh_enabled {
        let err = if latest_access_token_is_expired {
            anyhow!("codex auth refresh disabled and current access token expired")
        } else {
            anyhow!("codex auth refresh disabled for account `{}`", latest_route.account_name)
        };
        persist_codex_refresh_error(store, &latest_route, &latest, &err).await;
        return Err(err);
    }

    let refreshed = match refresh_auth(&latest_route, &latest).await {
        Ok(refreshed) => refreshed,
        Err(err) => {
            persist_codex_refresh_error(store, &latest_route, &latest, &err).await;
            return Err(err);
        },
    };
    let auth_json = refreshed_auth_json(&latest_route.auth_json, &latest, &refreshed)?;
    let next_parts = parse_auth_parts(&auth_json)?;
    store
        .save_codex_auth_update(ProviderCodexAuthUpdate {
            account_name: latest_route.account_name.clone(),
            expected_auth_json: latest_route.auth_json.clone(),
            auth_json,
            account_id: next_parts.account_id.clone(),
            status: KEY_STATUS_ACTIVE.to_string(),
            last_error: None,
            refreshed_at_ms: now_ms(),
        })
        .await?;
    Ok(next_parts.into_context())
}

pub(crate) async fn refresh_auth_json_for_route(
    route: &ProviderCodexRoute,
) -> anyhow::Result<ProviderCodexAuthUpdate> {
    let current = parse_auth_parts_allow_missing_access(&route.auth_json)?;
    let refreshed = refresh_auth(route, &current).await?;
    let auth_json = refreshed_auth_json(&route.auth_json, &current, &refreshed)?;
    let next_parts = parse_auth_parts(&auth_json)?;
    Ok(ProviderCodexAuthUpdate {
        account_name: route.account_name.clone(),
        expected_auth_json: route.auth_json.clone(),
        auth_json,
        account_id: next_parts.account_id,
        status: KEY_STATUS_ACTIVE.to_string(),
        last_error: None,
        refreshed_at_ms: now_ms(),
    })
}

pub(crate) async fn current_unexpired_context_for_route(
    route: &ProviderCodexRoute,
    store: &dyn ProviderRouteStore,
) -> anyhow::Result<Option<CodexCallContext>> {
    let Some(latest_route) = store
        .resolve_codex_account_route(&route.account_name)
        .await?
    else {
        return Ok(None);
    };
    let latest = parse_auth_parts_allow_missing_access(&latest_route.auth_json)?;
    if latest.access_token.is_empty() || access_token_is_expired(&latest.access_token) {
        return Ok(None);
    }
    Ok(Some(latest.into_context()))
}

pub(crate) async fn disable_auto_refresh_for_route(
    route: &ProviderCodexRoute,
    store: &dyn ProviderRouteStore,
) -> anyhow::Result<()> {
    store
        .set_codex_account_auto_refresh_enabled(&route.account_name, false, now_ms())
        .await
}

fn auth_parts_changed(previous: &CodexAuthParts, latest: &CodexAuthParts) -> bool {
    previous.access_token != latest.access_token
        || previous.refresh_token != latest.refresh_token
        || previous.id_token != latest.id_token
        || previous.account_id != latest.account_id
}

async fn persist_codex_refresh_error(
    store: &dyn ProviderRouteStore,
    route: &ProviderCodexRoute,
    latest: &CodexAuthParts,
    err: &anyhow::Error,
) {
    let error_message = format!("{err:#}");
    persist_codex_route_error(
        store,
        route,
        latest.account_id.clone(),
        KEY_STATUS_ACTIVE,
        error_message,
        "failed to persist codex refresh error",
    )
    .await;
}

pub(crate) async fn persist_terminal_request_auth_error(
    route: &ProviderCodexRoute,
    store: &dyn ProviderRouteStore,
    rejected_access_token: &str,
    status: reqwest::StatusCode,
    body: &[u8],
) {
    let latest_route = match store.resolve_codex_account_route(&route.account_name).await {
        Ok(Some(latest_route)) => latest_route,
        Ok(None) => return,
        Err(err) => {
            tracing::warn!(
                account_name = %route.account_name,
                error = ?err,
                "failed to reload codex account before persisting request auth error"
            );
            return;
        },
    };
    let latest = match parse_auth_parts_allow_missing_access(&latest_route.auth_json) {
        Ok(latest) => latest,
        Err(err) => {
            tracing::warn!(
                account_name = %route.account_name,
                error = ?err,
                "failed to parse latest codex auth before persisting request auth error"
            );
            return;
        },
    };
    if latest.access_token != rejected_access_token {
        return;
    }
    let error_message = format!(
        "codex request returned {status} after forced refresh: {}",
        String::from_utf8_lossy(body)
    );
    persist_codex_route_error(
        store,
        &latest_route,
        latest.account_id,
        KEY_STATUS_DISABLED,
        error_message,
        "failed to persist codex request auth error",
    )
    .await;
}

pub(crate) async fn disable_route_after_confirmed_terminal_auth_failure(
    route: &ProviderCodexRoute,
    store: &dyn ProviderRouteStore,
    error_message: String,
) {
    let latest_route = match store.resolve_codex_account_route(&route.account_name).await {
        Ok(Some(latest_route)) => latest_route,
        Ok(None) => return,
        Err(err) => {
            tracing::warn!(
                account_name = %route.account_name,
                error = ?err,
                "failed to reload codex account before disabling terminal auth route"
            );
            return;
        },
    };
    if !latest_route
        .cached_error_message
        .as_deref()
        .is_some_and(is_terminal_codex_auth_error)
    {
        return;
    }
    let account_id = parse_auth_parts_allow_missing_access(&latest_route.auth_json)
        .ok()
        .and_then(|parts| parts.account_id);
    persist_codex_route_error(
        store,
        &latest_route,
        account_id,
        KEY_STATUS_DISABLED,
        error_message,
        "failed to disable codex account after confirmed terminal auth failure",
    )
    .await;
}

async fn persist_codex_route_error(
    store: &dyn ProviderRouteStore,
    route: &ProviderCodexRoute,
    account_id: Option<String>,
    status: &str,
    error_message: String,
    log_message: &str,
) {
    if let Err(update_err) = store
        .save_codex_auth_update(ProviderCodexAuthUpdate {
            account_name: route.account_name.clone(),
            expected_auth_json: route.auth_json.clone(),
            auth_json: route.auth_json.clone(),
            account_id,
            status: status.to_string(),
            last_error: Some(error_message.clone()),
            refreshed_at_ms: now_ms(),
        })
        .await
    {
        tracing::warn!(
            account_name = %route.account_name,
            error = %error_message,
            update_error = ?update_err,
            "{log_message}"
        );
    }
}

impl CodexAuthParts {
    fn into_context(self) -> CodexCallContext {
        CodexCallContext {
            access_token: self.access_token,
            account_id: self.account_id,
            principal_id: self.principal_id,
            is_fedramp_account: self
                .id_token
                .as_deref()
                .is_some_and(id_token_is_fedramp_account),
        }
    }
}

fn parse_auth_parts(auth_json: &str) -> anyhow::Result<CodexAuthParts> {
    let value: Value = serde_json::from_str(auth_json).context("parse codex auth json")?;
    let access_token = optional_string(&value, &["access_token", "accessToken"])
        .or_else(|| {
            value
                .get("tokens")
                .and_then(|tokens| optional_string(tokens, &["access_token", "accessToken"]))
        })
        .ok_or_else(|| anyhow!("codex auth missing access token"))?;
    let refresh_token = optional_string(&value, &["refresh_token", "refreshToken"]).or_else(|| {
        value
            .get("tokens")
            .and_then(|tokens| optional_string(tokens, &["refresh_token", "refreshToken"]))
    });
    let id_token = optional_string(&value, &["id_token", "idToken"]).or_else(|| {
        value
            .get("tokens")
            .and_then(|tokens| optional_string(tokens, &["id_token", "idToken"]))
    });
    let account_id = optional_string(&value, &["account_id", "accountId"])
        .or_else(|| {
            value
                .get("tokens")
                .and_then(|tokens| optional_string(tokens, &["account_id", "accountId"]))
        })
        .or_else(|| {
            value
                .get("account")
                .and_then(|account| optional_string(account, &["id", "account_id", "accountId"]))
        });
    Ok(CodexAuthParts {
        access_token,
        refresh_token,
        id_token,
        account_id,
        principal_id: llm_access_core::store::codex_auth_principal_id(auth_json),
    })
}

fn parse_auth_parts_allow_missing_access(auth_json: &str) -> anyhow::Result<CodexAuthParts> {
    let value: Value = serde_json::from_str(auth_json).context("parse codex auth json")?;
    let access_token = optional_string(&value, &["access_token", "accessToken"])
        .or_else(|| {
            value
                .get("tokens")
                .and_then(|tokens| optional_string(tokens, &["access_token", "accessToken"]))
        })
        .unwrap_or_default();
    let refresh_token = optional_string(&value, &["refresh_token", "refreshToken"]).or_else(|| {
        value
            .get("tokens")
            .and_then(|tokens| optional_string(tokens, &["refresh_token", "refreshToken"]))
    });
    let id_token = optional_string(&value, &["id_token", "idToken"]).or_else(|| {
        value
            .get("tokens")
            .and_then(|tokens| optional_string(tokens, &["id_token", "idToken"]))
    });
    let account_id = optional_string(&value, &["account_id", "accountId"])
        .or_else(|| {
            value
                .get("tokens")
                .and_then(|tokens| optional_string(tokens, &["account_id", "accountId"]))
        })
        .or_else(|| {
            value
                .get("account")
                .and_then(|account| optional_string(account, &["id", "account_id", "accountId"]))
        });
    Ok(CodexAuthParts {
        access_token,
        refresh_token,
        id_token,
        account_id,
        principal_id: llm_access_core::store::codex_auth_principal_id(auth_json),
    })
}

async fn refresh_auth(
    route: &ProviderCodexRoute,
    current: &CodexAuthParts,
) -> anyhow::Result<RefreshResponse> {
    refresh_auth_for_proxy(route.proxy.as_ref(), current).await
}

async fn refresh_auth_for_proxy(
    proxy: Option<&ProviderProxyConfig>,
    current: &CodexAuthParts,
) -> anyhow::Result<RefreshResponse> {
    let refresh_token = current
        .refresh_token
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| anyhow!("no codex refresh_token available"))?;
    let response = provider_client(proxy)?
        .post(REFRESH_TOKEN_URL)
        .header("Content-Type", "application/json")
        .json(&RefreshRequest {
            client_id: CODEX_CLIENT_ID,
            grant_type: "refresh_token",
            refresh_token,
        })
        .send()
        .await
        .context("refresh codex token")?;
    if !response.status().is_success() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        bail!("codex refresh token returned {status}: {body}");
    }
    response
        .json()
        .await
        .context("parse codex refresh response")
}

pub(crate) fn oauth_context(auth_json: &str) -> anyhow::Result<CodexCallContext> {
    Ok(parse_auth_parts(auth_json)?.into_context())
}

pub(crate) async fn refresh_oauth_json(
    auth_json: &str,
    proxy: Option<&ProviderProxyConfig>,
) -> anyhow::Result<String> {
    let current = parse_auth_parts_allow_missing_access(auth_json)?;
    let refreshed = refresh_auth_for_proxy(proxy, &current).await?;
    refreshed_auth_json(auth_json, &current, &refreshed)
}

fn refreshed_auth_json(
    original_json: &str,
    current: &CodexAuthParts,
    refreshed: &RefreshResponse,
) -> anyhow::Result<String> {
    let mut value = serde_json::from_str::<Value>(original_json)
        .unwrap_or_else(|_| Value::Object(serde_json::Map::new()));
    let object = value
        .as_object_mut()
        .ok_or_else(|| anyhow!("codex auth json must be an object"))?;

    let access_token = refreshed
        .access_token
        .as_deref()
        .unwrap_or(current.access_token.as_str());
    let refresh_token = refreshed
        .refresh_token
        .as_deref()
        .or(current.refresh_token.as_deref());
    let id_token = refreshed
        .id_token
        .as_deref()
        .or(current.id_token.as_deref());

    if object.get("tokens").is_some() {
        let tokens = object
            .entry("tokens".to_string())
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
        let tokens = tokens
            .as_object_mut()
            .ok_or_else(|| anyhow!("codex auth tokens must be an object"))?;
        tokens.insert("access_token".to_string(), Value::String(access_token.to_string()));
        if let Some(refresh_token) = refresh_token {
            tokens.insert("refresh_token".to_string(), Value::String(refresh_token.to_string()));
        }
        if let Some(id_token) = id_token {
            tokens.insert("id_token".to_string(), Value::String(id_token.to_string()));
        }
    } else {
        object.insert("access_token".to_string(), Value::String(access_token.to_string()));
        if let Some(refresh_token) = refresh_token {
            object.insert("refresh_token".to_string(), Value::String(refresh_token.to_string()));
        }
        if let Some(id_token) = id_token {
            object.insert("id_token".to_string(), Value::String(id_token.to_string()));
        }
    }
    serde_json::to_string(&value).context("serialize refreshed codex auth")
}

pub(crate) fn access_token_is_expired(token: &str) -> bool {
    let Some(expires_at) = access_token_expiry(token) else {
        return false;
    };
    expires_at <= Utc::now()
}

fn access_token_expiry(token: &str) -> Option<DateTime<Utc>> {
    let payload = token.split('.').nth(1)?;
    let decoded = URL_SAFE_NO_PAD.decode(payload.as_bytes()).ok()?;
    let value: Value = serde_json::from_slice(&decoded).ok()?;
    let exp = value.get("exp")?.as_i64()?;
    DateTime::from_timestamp(exp, 0)
}

pub(crate) fn id_token_is_fedramp_account(id_token: &str) -> bool {
    let Some(payload_b64) = id_token.split('.').nth(1) else {
        return false;
    };
    let Ok(bytes) = URL_SAFE_NO_PAD.decode(payload_b64) else {
        return false;
    };
    let Ok(value) = serde_json::from_slice::<Value>(&bytes) else {
        return false;
    };
    value
        .get("https://api.openai.com/auth")
        .or_else(|| value.get("https://chatgpt.com"))
        .and_then(|auth| auth.get("chatgpt_account_is_fedramp"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

fn optional_string(value: &Value, fields: &[&str]) -> Option<String> {
    fields
        .iter()
        .find_map(|field| value.get(*field).and_then(Value::as_str))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
}

pub(crate) fn provider_client(
    proxy: Option<&ProviderProxyConfig>,
) -> anyhow::Result<reqwest::Client> {
    crate::provider::provider_client(proxy)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use chrono::Duration;
    use llm_access_core::{
        provider::RouteStrategy,
        store::{AuthenticatedKey, ProviderKiroAuthUpdate, ProviderKiroRoute},
    };
    use serde_json::json;

    use super::*;

    #[derive(Clone)]
    struct TestRouteStore {
        latest_codex_route: Arc<Mutex<Option<ProviderCodexRoute>>>,
        codex_updates: Arc<Mutex<Vec<ProviderCodexAuthUpdate>>>,
    }

    #[async_trait]
    impl ProviderRouteStore for TestRouteStore {
        async fn resolve_codex_route(
            &self,
            _key: &AuthenticatedKey,
        ) -> anyhow::Result<Option<ProviderCodexRoute>> {
            Ok(self.latest_codex_route.lock().expect("route").clone())
        }

        async fn resolve_codex_account_route(
            &self,
            account_name: &str,
        ) -> anyhow::Result<Option<ProviderCodexRoute>> {
            let route = self.latest_codex_route.lock().expect("route").clone();
            Ok(route.filter(|route| route.account_name == account_name))
        }

        async fn resolve_kiro_route(
            &self,
            _key: &AuthenticatedKey,
        ) -> anyhow::Result<Option<ProviderKiroRoute>> {
            Ok(None)
        }

        async fn save_kiro_auth_update(
            &self,
            _update: ProviderKiroAuthUpdate,
        ) -> anyhow::Result<()> {
            Ok(())
        }

        async fn save_codex_auth_update(
            &self,
            update: ProviderCodexAuthUpdate,
        ) -> anyhow::Result<()> {
            self.codex_updates.lock().expect("updates").push(update);
            Ok(())
        }

        async fn set_codex_account_auto_refresh_enabled(
            &self,
            _account_name: &str,
            _enabled: bool,
            _updated_at_ms: i64,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn refresh_uses_latest_stored_auth_after_guarded_reload() {
        let stale_route = codex_route_with_auth(auth_json(expired_token(), None));
        let latest_access_token = future_token();
        let latest_route = codex_route_with_auth(auth_json(
            latest_access_token.clone(),
            Some("latest-refresh-token"),
        ));
        let store = TestRouteStore {
            latest_codex_route: Arc::new(Mutex::new(Some(latest_route))),
            codex_updates: Arc::new(Mutex::new(Vec::new())),
        };

        let context = ensure_context_for_route(&stale_route, &store, false)
            .await
            .expect("refresh context should use latest stored auth");

        assert_eq!(context.access_token, latest_access_token);
        assert_eq!(
            context.file_owner(&stale_route.account_name),
            llm_access_core::store::CodexFileOwner::from_route(
                store
                    .latest_codex_route
                    .lock()
                    .expect("route")
                    .as_ref()
                    .expect("latest")
            )
        );
        assert!(
            store.codex_updates.lock().expect("updates").is_empty(),
            "latest usable auth should not be rewritten"
        );
    }

    #[tokio::test]
    async fn refreshed_file_owner_tracks_replaced_identity_instead_of_stale_route() {
        let stale_route = codex_route_with_auth(auth_json(expired_token(), None));
        let latest_route = codex_route_with_auth(
            json!({
                "access_token": future_token(),
                "tokens": {"account_id": "replacement-workspace"}
            })
            .to_string(),
        );
        let store = TestRouteStore {
            latest_codex_route: Arc::new(Mutex::new(Some(latest_route.clone()))),
            codex_updates: Arc::new(Mutex::new(Vec::new())),
        };
        let context = ensure_context_for_route(&stale_route, &store, false)
            .await
            .expect("fresh context");
        let owner = context.file_owner(&stale_route.account_name);
        assert!(owner.matches_route(&latest_route));
        assert!(!owner.matches_route(&stale_route));
    }

    #[tokio::test]
    async fn forced_refresh_uses_latest_auth_when_stored_token_changed() {
        let stale_route = codex_route_with_auth(auth_json(future_token(), Some("stale-refresh")));
        let latest_access_token = future_token();
        let latest_route = codex_route_with_auth(auth_json(
            latest_access_token.clone(),
            Some("latest-refresh-token"),
        ));
        let store = TestRouteStore {
            latest_codex_route: Arc::new(Mutex::new(Some(latest_route))),
            codex_updates: Arc::new(Mutex::new(Vec::new())),
        };

        let context = ensure_context_for_route(&stale_route, &store, true)
            .await
            .expect("forced refresh should use changed stored auth");

        assert_eq!(context.access_token, latest_access_token);
        assert!(
            store.codex_updates.lock().expect("updates").is_empty(),
            "changed latest auth should avoid a second refresh request"
        );
    }

    #[tokio::test]
    async fn refresh_failure_persists_last_error_on_account() {
        let expired_route = codex_route_with_auth(auth_json(expired_token(), None));
        let store = TestRouteStore {
            latest_codex_route: Arc::new(Mutex::new(Some(expired_route.clone()))),
            codex_updates: Arc::new(Mutex::new(Vec::new())),
        };

        let err = ensure_context_for_route(&expired_route, &store, false)
            .await
            .expect_err("missing refresh token should fail");

        let err_text = format!("{err:#}");
        assert!(!err_text.trim().is_empty());
        let updates = store.codex_updates.lock().expect("updates");
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].account_name, "codex-account");
        assert_eq!(updates[0].status, KEY_STATUS_ACTIVE);
        assert_eq!(updates[0].last_error.as_deref(), Some(err_text.as_str()));
    }

    #[tokio::test]
    async fn confirmed_terminal_auth_failure_disables_latest_route() {
        let mut latest_route =
            codex_route_with_auth(auth_json(future_token(), Some("invalid-refresh-token")));
        latest_route.cached_error_message = Some(
            "codex refresh token returned 401 Unauthorized: \
             {\"error\":{\"code\":\"refresh_token_invalidated\"}}"
                .to_string(),
        );
        let store = TestRouteStore {
            latest_codex_route: Arc::new(Mutex::new(Some(latest_route.clone()))),
            codex_updates: Arc::new(Mutex::new(Vec::new())),
        };

        disable_route_after_confirmed_terminal_auth_failure(
            &latest_route,
            &store,
            "access token also returned token_revoked".to_string(),
        )
        .await;

        let updates = store.codex_updates.lock().expect("updates");
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].status, KEY_STATUS_DISABLED);
        assert_eq!(updates[0].auth_json, latest_route.auth_json);
        assert_eq!(
            updates[0].last_error.as_deref(),
            Some("access token also returned token_revoked")
        );
    }

    #[tokio::test]
    async fn confirmed_terminal_auth_failure_does_not_disable_reauthenticated_route() {
        let stale_route =
            codex_route_with_auth(auth_json(expired_token(), Some("invalid-refresh-token")));
        let latest_route =
            codex_route_with_auth(auth_json(future_token(), Some("replacement-refresh-token")));
        let store = TestRouteStore {
            latest_codex_route: Arc::new(Mutex::new(Some(latest_route))),
            codex_updates: Arc::new(Mutex::new(Vec::new())),
        };

        disable_route_after_confirmed_terminal_auth_failure(
            &stale_route,
            &store,
            "stale refresh token was invalidated".to_string(),
        )
        .await;

        assert!(store.codex_updates.lock().expect("updates").is_empty());
    }

    #[tokio::test]
    async fn rejected_request_does_not_disable_reauthenticated_route() {
        let rejected_access_token = future_token();
        let stale_route = codex_route_with_auth(auth_json(
            rejected_access_token.clone(),
            Some("stale-refresh-token"),
        ));
        let replacement_access_token = jwt_with_exp((Utc::now() + Duration::hours(2)).timestamp());
        let latest_route = codex_route_with_auth(auth_json(
            replacement_access_token,
            Some("replacement-refresh-token"),
        ));
        let store = TestRouteStore {
            latest_codex_route: Arc::new(Mutex::new(Some(latest_route))),
            codex_updates: Arc::new(Mutex::new(Vec::new())),
        };

        persist_terminal_request_auth_error(
            &stale_route,
            &store,
            &rejected_access_token,
            reqwest::StatusCode::UNAUTHORIZED,
            br#"{"error":{"code":"token_invalidated"}}"#,
        )
        .await;

        assert!(store.codex_updates.lock().expect("updates").is_empty());
    }

    #[tokio::test]
    async fn disabled_auto_refresh_uses_existing_access_token_without_refresh() {
        let mut route = codex_route_with_auth(auth_json(future_token(), Some("refresh-token")));
        route.auth_refresh_enabled = false;
        let store = TestRouteStore {
            latest_codex_route: Arc::new(Mutex::new(Some(route.clone()))),
            codex_updates: Arc::new(Mutex::new(Vec::new())),
        };

        let context = ensure_context_for_route(&route, &store, false)
            .await
            .expect("valid access token should still be usable");

        assert!(!context.access_token.is_empty());
        assert!(store.codex_updates.lock().expect("updates").is_empty());
    }

    #[tokio::test]
    async fn disabled_auto_refresh_blocks_refresh_when_access_token_is_expired() {
        let mut route = codex_route_with_auth(auth_json(expired_token(), Some("refresh-token")));
        route.auth_refresh_enabled = false;
        let store = TestRouteStore {
            latest_codex_route: Arc::new(Mutex::new(Some(route.clone()))),
            codex_updates: Arc::new(Mutex::new(Vec::new())),
        };

        let err = ensure_context_for_route(&route, &store, false)
            .await
            .expect_err("disabled auto refresh should block refresh attempts");

        assert!(err.to_string().contains("refresh disabled"));
        let updates = store.codex_updates.lock().expect("updates");
        assert_eq!(updates.len(), 1);
        assert!(updates[0]
            .last_error
            .as_deref()
            .is_some_and(|message| message.contains("refresh disabled")));
    }

    fn codex_route_with_auth(auth_json: String) -> ProviderCodexRoute {
        ProviderCodexRoute {
            rpm_identity: "codex-account".to_string(),
            account_name: "codex-account".to_string(),
            installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".to_string(),
            account_group_id_at_event: None,
            route_strategy_at_event: RouteStrategy::Auto,
            auth_json,
            map_gpt53_codex_to_spark: false,
            auth_refresh_enabled: true,
            default_environment: None,
            session_capacity: Default::default(),
            moderation_enabled: true,
            codex_fast_enabled: true,
            codex_fast_mode: llm_access_core::store::CodexFastMode::Passthrough,
            codex_strict_session_rejection_enabled: false,
            codex_image_generation_enabled: true,
            codex_image_direct_generation_enabled: false,
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            account_request_max_concurrency: None,
            account_request_rpm_limit: llm_access_core::store::DEFAULT_CODEX_ACCOUNT_RPM_LIMIT,
            account_request_min_start_interval_ms: None,
            account_codex_fast_enabled: false,
            account_codex_image_generation_enabled: true,
            account_codex_image_generation_max_concurrency:
                llm_access_core::store::DEFAULT_CODEX_IMAGE_GENERATION_MAX_CONCURRENCY,
            cached_error_message: None,
            proxy: None,
        }
    }

    fn auth_json(access_token: String, refresh_token: Option<&str>) -> String {
        let mut value = json!({
            "tokens": {
                "access_token": access_token,
                "account_id": "account-id"
            }
        });
        if let Some(refresh_token) = refresh_token {
            value["tokens"]["refresh_token"] = json!(refresh_token);
        }
        value.to_string()
    }

    fn expired_token() -> String {
        jwt_with_exp((Utc::now() - Duration::minutes(5)).timestamp())
    }

    fn future_token() -> String {
        jwt_with_exp((Utc::now() + Duration::hours(1)).timestamp())
    }

    fn jwt_with_exp(exp: i64) -> String {
        let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"none"}"#);
        let payload = URL_SAFE_NO_PAD.encode(format!(r#"{{"exp":{exp}}}"#));
        format!("{header}.{payload}.signature")
    }
}
