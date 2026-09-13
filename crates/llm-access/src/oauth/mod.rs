//! Shared OAuth control-plane API used by the independent OAuth binary.

use std::{collections::HashMap, sync::Arc};

use axum::{
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use llm_access_core::store::{
    AdminCodexAccountStore, AdminConfigStore, ManagedAccountStore, PublicStatusStore,
};
use llm_access_store::{
    oauth::{OAuthCredential, OAuthProvider},
    postgres::PostgresControlRepository,
};
use serde::Deserialize;
use serde_json::{json, Value};

mod availability;
mod browser_session;
/// Provider login metadata and public client registrations.
pub mod provider;

/// The gateway process responsible for applying a credential mutation.
#[derive(Debug, Clone, Copy)]
pub enum OAuthAdminPlane {
    /// Main Codex gateway and its dispatch cache.
    Codex,
    /// Cursor/Grok gateway and its dispatch cache.
    Cursor,
    /// Antigravity gateway and its dispatch cache.
    Antigravity,
}

impl OAuthAdminPlane {
    fn accepts(self, provider: OAuthProvider) -> bool {
        matches!(
            (self, provider),
            (Self::Codex, OAuthProvider::Codex)
                | (
                    Self::Cursor,
                    OAuthProvider::Cursor | OAuthProvider::Grok | OAuthProvider::GrokBot
                )
                | (Self::Antigravity, OAuthProvider::Antigravity)
        )
    }
}

/// Internal response marker: the Cursor process must publish this account's
/// committed credential change before returning the HTTP response.
#[derive(Clone)]
pub struct OAuthAccountChanged(pub String);

fn changed_response(value: Value, credential: &OAuthCredential) -> Response {
    let mut response = Json(value).into_response();
    if let Some(binding) = &credential.session.binding {
        response
            .extensions_mut()
            .insert(OAuthAccountChanged(binding.account_name.clone()));
    }
    response
}

#[derive(Clone)]
struct AdminState {
    repository: Arc<PostgresControlRepository>,
    plane: OAuthAdminPlane,
    browser_sessions: browser_session::BrowserSessions,
}

/// Mount only the provider plane owned by this process.
pub fn router(repository: Arc<PostgresControlRepository>, plane: OAuthAdminPlane) -> Router {
    let prefix = match plane {
        OAuthAdminPlane::Codex => "/admin/llm-gateway/oauth",
        OAuthAdminPlane::Cursor => "/admin/cursor-gateway/oauth",
        OAuthAdminPlane::Antigravity => "/admin/antigravity-gateway/oauth",
    };
    let account_path = if matches!(plane, OAuthAdminPlane::Antigravity) {
        "/sessions/{id}/managed-account"
    } else {
        "/sessions/{id}/cursor-account"
    };
    Router::new()
        .nest(
            prefix,
            Router::new()
                .merge(browser_session::router())
                .route("/sessions", get(list).post(login))
                .route("/bindings/{name}", get(binding))
                .route("/sessions/{id}/logout", post(logout))
                .route("/sessions/{id}/replace", post(replace))
                .route("/sessions/{id}/refresh", post(refresh))
                .merge(inference_credential_routes())
                .route(account_path, post(create_managed_account)),
        )
        .layer(DefaultBodyLimit::max(128 * 1024))
        .with_state(AdminState {
            repository,
            plane,
            browser_sessions: browser_session::BrowserSessions::default(),
        })
}

type ApiResult = Result<Json<Value>, ApiError>;
struct ApiError(StatusCode, &'static str);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error": self.1}))).into_response()
    }
}

fn authorize(headers: &HeaderMap) -> Result<(), ApiError> {
    crate::admin::ensure_admin_access(headers).map_err(|_| {
        ApiError(
            StatusCode::FORBIDDEN,
            "OAuth administration requires local access or an admin token",
        )
    })
}

fn uuid(value: &str) -> Result<(), ApiError> {
    uuid::Uuid::parse_str(value)
        .map(|_| ())
        .map_err(|_| ApiError(StatusCode::BAD_REQUEST, "Invalid OAuth ID"))
}

impl AdminState {
    async fn credential(&self, id: &str) -> Result<OAuthCredential, ApiError> {
        uuid(id)?;
        let credential = self
            .repository
            .oauth_credential(id)
            .await
            .map_err(|_| ApiError(StatusCode::NOT_FOUND, "OAuth session is unavailable"))?;
        if !self.plane.accepts(credential.session.provider) {
            return Err(ApiError(StatusCode::BAD_REQUEST, "OAuth belongs to another gateway"));
        }
        Ok(credential)
    }
}

async fn binding(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> ApiResult {
    authorize(&headers)?;
    let session = state
        .repository
        .oauth_account_binding(&name, matches!(state.plane, OAuthAdminPlane::Codex))
        .await
        .map_err(|_| ApiError(StatusCode::SERVICE_UNAVAILABLE, "OAuth registry is unavailable"))?;
    Ok(Json(json!({"session": session})))
}

async fn list(State(state): State<AdminState>, headers: HeaderMap) -> ApiResult {
    authorize(&headers)?;
    let credentials = state
        .repository
        .list_oauth_credentials()
        .await
        .map_err(|_| {
            ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "OAuth registry is unavailable; check migration 80",
            )
        })?;
    let mut accounts = HashMap::new();
    match state.plane {
        OAuthAdminPlane::Codex => {
            let inventory = state
                .repository
                .list_admin_codex_accounts()
                .await
                .map_err(|_| {
                    ApiError(StatusCode::BAD_GATEWAY, "Cannot load Codex account inventory")
                })?;
            let status = state
                .repository
                .codex_rate_limit_status()
                .await
                .map_err(|_| {
                    ApiError(StatusCode::BAD_GATEWAY, "Cannot load Codex account status")
                })?;
            for account in
                crate::admin::apply_cached_codex_status_to_admin_accounts(inventory, Some(status))
            {
                accounts.insert(
                    account.name.clone(),
                    serde_json::to_value(account).map_err(|_| {
                        ApiError(StatusCode::INTERNAL_SERVER_ERROR, "Cannot encode account")
                    })?,
                );
            }
        },
        OAuthAdminPlane::Cursor | OAuthAdminPlane::Antigravity => {
            for account in state
                .repository
                .list_managed_accounts()
                .await
                .map_err(|_| {
                    ApiError(StatusCode::BAD_GATEWAY, "Cannot load managed account inventory")
                })?
            {
                accounts.insert(
                    account.name.clone(),
                    serde_json::to_value(account).map_err(|_| {
                        ApiError(StatusCode::INTERNAL_SERVER_ERROR, "Cannot encode account")
                    })?,
                );
            }
        },
    }
    let mut sessions = Vec::new();
    for credential in credentials
        .into_iter()
        .filter(|c| state.plane.accepts(c.session.provider))
    {
        let mut session = credential.session;
        let identity = provider::credential_metadata(session.provider, &credential.auth_json)
            .map_err(|_| {
                ApiError(StatusCode::INTERNAL_SERVER_ERROR, "Cannot decode stored OAuth credential")
            })?;
        if let (Some(metadata), Some(identity)) =
            (session.metadata.as_object_mut(), identity.as_object())
        {
            for (key, value) in identity {
                if !value.is_null() || !metadata.contains_key(key) {
                    metadata.insert(key.clone(), value.clone());
                }
            }
        }
        let account = session
            .binding
            .as_ref()
            .and_then(|binding| accounts.get(&binding.account_name));
        if let Some(account) = account {
            session.metadata["account_status"] = account["status"].clone();
            let stamp = account["last_usage_success_at"]
                .as_i64()
                .or(account["upstream_snapshot_at_ms"].as_i64());
            let bound_at = session.metadata["bound_at_ms"]
                .as_i64()
                .unwrap_or(session.created_at_ms);
            if stamp.is_some_and(|stamp| {
                // Observations and token refreshes update this OAuth without
                // changing its identity. Retain its last successful allowance
                // after a later failure. A new binding rejects any displaced
                // login's snapshot even if a reader still has it cached.
                stamp >= bound_at && stamp > session.checked_at_ms.unwrap_or(0)
            }) {
                session.metadata["quota"] = if session.provider == OAuthProvider::Codex {
                    json!({"primary_remaining_percent": account["primary_remaining_percent"],
                        "secondary_remaining_percent": account["secondary_remaining_percent"],
                        "reset_credits_available": account["rate_limit_reset_credits_available"]})
                } else {
                    account["upstream_snapshot"].clone()
                };
                session.checked_at_ms = stamp;
            }
            for key in ["email", "account_id", "plan_type"] {
                let target = if key == "plan_type" { "plan" } else { key };
                if session.metadata[target].is_null() && !account[key].is_null() {
                    session.metadata[target] = account[key].clone();
                }
            }
        }
        session.metadata["availability"] = availability::view(&session, account, now_ms());
        sessions.push(session);
    }
    Ok(Json(json!({"sessions": sessions, "generated_at_ms": now_ms()})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LoginRequest {
    id: String,
    provider: OAuthProvider,
    auth_json: Value,
}

async fn login(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Json(mut request): Json<LoginRequest>,
) -> Result<Response, ApiError> {
    authorize(&headers)?;
    uuid(&request.id)?;
    if !state.plane.accepts(request.provider) {
        return Err(ApiError(StatusCode::BAD_REQUEST, "Wrong OAuth gateway"));
    }
    let metadata = provider::credential_metadata(request.provider, &request.auth_json.to_string())
        .map_err(|_| ApiError(StatusCode::BAD_REQUEST, "Invalid OAuth credential"))?;
    if metadata["has_access_token"] != true {
        return Err(ApiError(StatusCode::BAD_REQUEST, "Completed login has no access token"));
    }
    if request.provider == OAuthProvider::Codex && !metadata["account_id"].is_null() {
        let tokens = if request.auth_json.get("tokens").is_some() {
            &mut request.auth_json["tokens"]
        } else {
            &mut request.auth_json
        };
        tokens["account_id"] = metadata["account_id"].clone();
    }
    let account = if request.provider == OAuthProvider::Antigravity {
        Some(llm_access_antigravity_protocol::oauth::login_account(
            &request.id,
            &request.auth_json.to_string(),
            &metadata,
            now_ms(),
        ))
    } else {
        None
    };
    let session = state
        .repository
        .create_oauth_session_with_account(
            &request.id,
            request.provider,
            &request.auth_json.to_string(),
            &metadata,
            now_ms(),
            account.as_ref(),
        )
        .await
        .map_err(|error| {
            tracing::error!(%error, provider = ?request.provider, id = %request.id, "failed to persist OAuth login");
            ApiError(
                StatusCode::CONFLICT,
                "Could not save OAuth login; reload its ID before retrying",
            )
        })?;
    let mut response=Json(json!({"account_save":account.as_ref().map(|_|json!({"state":if session.binding.is_some(){"saved"}else{"failed"},"account_name":session.binding.as_ref().map(|binding|&binding.account_name)})),"session": session})).into_response();
    if let Some(binding) = session.binding {
        response
            .extensions_mut()
            .insert(OAuthAccountChanged(binding.account_name));
    }
    Ok(response)
}

async fn create_managed_account(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(mut body): Json<Value>,
) -> Result<Response, ApiError> {
    authorize(&headers)?;
    let _guard = oauth_lock(&id).await?;
    let credential = state.credential(&id).await?;
    if credential.session.provider == OAuthProvider::Codex
        || credential.session.status != "active"
        || credential.session.binding.is_some()
    {
        return Err(ApiError(StatusCode::CONFLICT, "An active unbound managed OAuth is required"));
    }
    let fields = body
        .as_object_mut()
        .ok_or(ApiError(StatusCode::BAD_REQUEST, "Expected account settings"))?;
    if fields.contains_key("auth_json") || fields.contains_key("upstream_provider") {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "Credentials and upstream come from the selected OAuth",
        ));
    }
    fields.insert("upstream_provider".into(), json!(credential.session.provider.as_str()));
    fields.insert(
        "auth_json".into(),
        serde_json::from_str(&credential.auth_json)
            .map_err(|_| ApiError(StatusCode::CONFLICT, "Stored OAuth credential is invalid"))?,
    );
    let request: crate::admin::CreateManagedAccountRequest = serde_json::from_value(body)
        .map_err(|_| ApiError(StatusCode::BAD_REQUEST, "Invalid account settings"))?;
    let account = match crate::admin::normalize_new_managed_account(request) {
        Ok(account) => account,
        Err(error) => return Ok(error.into_response()),
    };
    let account = state
        .repository
        .create_managed_account_from_oauth(&credential, account)
        .await
        .map_err(|_| {
            ApiError(
                StatusCode::CONFLICT,
                "Account already exists or OAuth changed; reload before retrying",
            )
        })?;
    let mut response = Json(json!({"account": account, "oauth_id": id})).into_response();
    response
        .extensions_mut()
        .insert(OAuthAccountChanged(account.name));
    Ok(response)
}

async fn logout(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    authorize(&headers)?;
    let _oauth_guard = oauth_lock(&id).await?;
    let current = state.credential(&id).await?;
    let _account_guard = account_lock(&current).await?;
    let credential = state
        .repository
        .logout_oauth_session(&id, now_ms())
        .await
        .map_err(|_| ApiError(StatusCode::CONFLICT, "OAuth changed; reload before logging out"))?;
    let outcome = if credential.session.status == "signed_out" {
        credential
            .session
            .revocation
            .as_deref()
            .unwrap_or("local_only")
            .to_string()
    } else {
        match provider::revoke(&credential).await {
            Ok(outcome) => outcome.into(),
            Err(_) => "failed".into(),
        }
    };
    let metadata =
        provider::credential_metadata(credential.session.provider, &credential.auth_json)
            .unwrap_or_else(|_| json!({}));
    let recorded = state
        .repository
        .set_oauth_revocation(&id, &outcome, &metadata)
        .await
        .is_ok();
    Ok(changed_response(
        json!({"id": id, "status": "signed_out", "revocation": outcome,
        "revocation_recorded": recorded}),
        &credential,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplaceRequest {
    new_oauth_id: String,
}

async fn replace(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(request): Json<ReplaceRequest>,
) -> Result<Response, ApiError> {
    authorize(&headers)?;
    if id == request.new_oauth_id {
        return Err(ApiError(StatusCode::BAD_REQUEST, "Replacement OAuth must be different"));
    }
    let mut ids = [&id, &request.new_oauth_id];
    ids.sort();
    let _first_guard = oauth_lock(ids[0]).await?;
    let _second_guard = oauth_lock(ids[1]).await?;
    let old = state.credential(&id).await?;
    let new = state.credential(&request.new_oauth_id).await?;
    let _account_guard = account_lock(&old).await?;
    if old.session.provider != new.session.provider {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "OAuth provider must match the target account",
        ));
    }
    state
        .repository
        .replace_oauth_session(&id, &request.new_oauth_id, now_ms())
        .await
        .map_err(|_| {
            ApiError(
                StatusCode::CONFLICT,
                "Binding changed or replacement OAuth is not active and unbound; reload before \
                 retrying",
            )
        })?;
    Ok(changed_response(
        json!({"previous_oauth_id": id, "oauth_id": request.new_oauth_id, "binding": old.session.binding}),
        &old,
    ))
}

async fn refresh(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    authorize(&headers)?;
    let _guard = oauth_lock(&id).await?;
    let credential = state.credential(&id).await?;
    let _account_guard = account_lock(&credential).await?;
    // A background refresh may have completed while this request waited.
    let credential = state.credential(&id).await?;
    if credential.session.status != "active" {
        return Err(ApiError(StatusCode::CONFLICT, "OAuth is signed out"));
    }
    let config = state
        .repository
        .get_admin_runtime_config()
        .await
        .map_err(|_| ApiError(StatusCode::BAD_GATEWAY, "Cannot load provider configuration"))?;
    let installation_id = if let Some(binding) = &credential.session.binding {
        if binding.provider == OAuthProvider::Codex {
            state
                .repository
                .get_admin_codex_account(&binding.account_name)
                .await
                .ok()
                .flatten()
                .map(|a| a.installation_id)
                .unwrap_or_else(|| id.clone())
        } else {
            id.clone()
        }
    } else {
        id.clone()
    };
    let auth = match provider::refreshed_auth(&credential).await {
        Ok(auth) => auth,
        Err(error) => {
            let _ = state
                .repository
                .save_oauth_observation(
                    &credential,
                    &credential.auth_json,
                    &credential.session.metadata,
                    Some(provider::check_error_code(credential.session.provider, &error)),
                    now_ms(),
                )
                .await;
            return Err(ApiError(
                StatusCode::BAD_GATEWAY,
                "OAuth token refresh failed; check provider login and proxy",
            ));
        },
    };
    // Persist rotations even when the secondary allowance call fails. Losing a
    // rotated refresh token would invalidate the next refresh attempt.
    let result =
        provider::inspect(&credential, &auth, &installation_id, &config.codex_client_version).await;
    let (metadata, error) = match result {
        Ok(metadata) => (metadata, None),
        Err(error) => (
            credential.session.metadata.clone(),
            Some(provider::check_error_code(credential.session.provider, &error)),
        ),
    };
    state
        .repository
        .save_oauth_observation(&credential, &auth, &metadata, error, now_ms())
        .await
        .map_err(|_| {
            ApiError(
                StatusCode::CONFLICT,
                "OAuth changed during the check; reload its current state",
            )
        })?;
    Ok(changed_response(json!({"id": id, "metadata": metadata, "error": error}), &credential))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg(feature = "cursor-providers")]
struct InferenceCredentialRequest {
    renewal_credential: String,
}

#[cfg(feature = "cursor-providers")]
async fn bind_inference_credential(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(request): Json<InferenceCredentialRequest>,
) -> Result<Response, ApiError> {
    authorize(&headers)?;
    let _guard = oauth_lock(&id).await?;
    let credential = state.credential(&id).await?;
    let _account_guard = account_lock(&credential).await?;
    let credential = state.credential(&id).await?;
    if credential.session.provider != OAuthProvider::GrokBot
        || credential.session.status != "active"
    {
        return Err(ApiError(StatusCode::BAD_REQUEST, "An active Grok Bot OAuth is required"));
    }
    let renewal = request.renewal_credential.trim();
    if renewal.is_empty() || renewal.len() > 8192 {
        return Err(ApiError(StatusCode::BAD_REQUEST, "Invalid Grok Bot inference credential"));
    }
    let mut auth: Value = serde_json::from_str(&credential.auth_json)
        .map_err(|_| ApiError(StatusCode::INTERNAL_SERVER_ERROR, "Cannot decode OAuth"))?;
    auth["grok_bot_inference_renewal_credential"] = json!(renewal);
    let auth = auth.to_string();
    llm_access_cursor_protocol::providers::grok_bot::validate_inference_credential(
        &provider::managed_credential(&credential, &auth),
    )
    .await
    .map_err(|_| {
        ApiError(
            StatusCode::BAD_GATEWAY,
            "Bot inference credential verification failed; existing OAuth is unchanged",
        )
    })?;
    // This endpoint is Bot-only; the Codex installation/version inputs are not
    // used by its snapshot adapter. Refresh quota as well as the login labels.
    let metadata = provider::inspect(&credential, &auth, &id, "")
        .await
        .map_err(|_| {
            ApiError(StatusCode::BAD_GATEWAY, "Cannot verify Bot OAuth identity and quota")
        })?;
    state
        .repository
        .save_oauth_observation(&credential, &auth, &metadata, None, now_ms())
        .await
        .map_err(|_| {
            ApiError(
                StatusCode::CONFLICT,
                "OAuth changed during verification; reload before retrying",
            )
        })?;
    Ok(changed_response(json!({"id":id,"metadata":metadata}), &credential))
}

pub(super) fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

async fn oauth_lock(id: &str) -> Result<tokio::sync::OwnedMutexGuard<()>, ApiError> {
    uuid(id)?;
    Ok(llm_access_support::refresh_lock::account_refresh_lock("oauth", id)
        .map_err(|_| {
            ApiError(StatusCode::INTERNAL_SERVER_ERROR, "Cannot coordinate OAuth operation")
        })?
        .lock_owned()
        .await)
}

async fn account_lock(
    credential: &OAuthCredential,
) -> Result<Option<tokio::sync::OwnedMutexGuard<()>>, ApiError> {
    let Some(binding) = &credential.session.binding else {
        return Ok(None);
    };
    let provider = if binding.provider == OAuthProvider::Codex { "codex" } else { "cursor" };
    Ok(Some(
        llm_access_support::refresh_lock::account_refresh_lock(provider, &binding.account_name)
            .map_err(|_| {
                ApiError(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Cannot coordinate account OAuth operation",
                )
            })?
            .lock_owned()
            .await,
    ))
}

fn inference_credential_routes() -> Router<AdminState> {
    #[cfg(feature = "cursor-providers")]
    {
        Router::new().route("/sessions/{id}/inference-credential", post(bind_inference_credential))
    }
    #[cfg(not(feature = "cursor-providers"))]
    {
        Router::new()
    }
}
