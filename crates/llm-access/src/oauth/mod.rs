//! Shared OAuth control-plane API used by the independent OAuth binary.

use std::{collections::HashMap, sync::Arc};

use axum::{
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use llm_access_core::store::ManagedAccountStore;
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
    browser_sessions: browser_session::BrowserSessions,
}

/// Mount only the provider plane owned by this process.
pub fn router(repository: Arc<PostgresControlRepository>) -> Router {
    let prefix = "/admin/cursor-gateway/oauth";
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
                .route("/sessions/{id}/cursor-account", post(create_managed_account)),
        )
        .route(
            "/admin/cursor-gateway/grok/logins/{id}/bind",
            post(bind_grok).layer(DefaultBodyLimit::max(4096)),
        )
        .layer(DefaultBodyLimit::max(128 * 1024))
        .with_state(AdminState {
            repository,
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
        .oauth_account_binding(&name)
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
            for account in state
                .repository
                .list_managed_accounts()
                .await
                .map_err(|_| {
                    ApiError(StatusCode::BAD_GATEWAY, "Cannot load managed account inventory")
                })?
            {
                if !llm_access_core::store::AccountScope::Cursor.allows(account.upstream_provider) {continue;}
                accounts.insert(
                    account.name.clone(),
                    serde_json::to_value(account).map_err(|_| {
                        ApiError(StatusCode::INTERNAL_SERVER_ERROR, "Cannot encode account")
                    })?,
                );
            }
    let mut sessions = Vec::new();
    for credential in credentials
        .into_iter()
    {
        let mut session = credential.session;
        let identity = provider::credential_metadata(&credential.auth_json)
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
                session.metadata["quota"] = account["upstream_snapshot"].clone();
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
    Json(request): Json<LoginRequest>,
) -> Result<Response, ApiError> {
    authorize(&headers)?;
    uuid(&request.id)?;
    let metadata = provider::credential_metadata(&request.auth_json.to_string())
        .map_err(|_| ApiError(StatusCode::BAD_REQUEST, "Invalid OAuth credential"))?;
    if metadata["has_access_token"] != true {
        return Err(ApiError(StatusCode::BAD_REQUEST, "Completed login has no access token"));
    }
    let session = state
        .repository
        .create_oauth_session_with_account(
            &request.id,
            request.provider,
            &request.auth_json.to_string(),
            &metadata,
            now_ms(),
            None,
        )
        .await
        .map_err(|error| {
            tracing::error!(%error, provider = ?request.provider, id = %request.id, "failed to persist OAuth login");
            ApiError(
                StatusCode::CONFLICT,
                "Could not save OAuth login; reload its ID before retrying",
            )
        })?;
    Ok(Json(json!({"session": session})).into_response())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GrokBinding {
    name: String,
    label: Option<String>,
    request_rpm_limit: u64,
    request_max_concurrency: Option<u64>,
}

impl GrokBinding {
    fn settings(self, credential: &OAuthCredential) -> Result<Value, ApiError> {
        if credential.session.provider != OAuthProvider::Grok {
            return Err(ApiError(StatusCode::NOT_FOUND, "Grok login not found"));
        }
        let metadata = &credential.session.metadata;
        Ok(json!({
            "name":self.name, "label":self.label,
            "request_rpm_limit":self.request_rpm_limit,
            "request_max_concurrency":self.request_max_concurrency,
            "email":metadata["email"].as_str(),
            "user_id":metadata["subject"].as_str(),
        }))
    }
}

#[cfg(test)]
mod grok_binding_tests {
    use super::*;

    #[test]
    fn binding_never_accepts_provider_credentials_or_identity_from_the_browser() {
        let settings = || json!({"name":"grok-new","request_rpm_limit":20});
        for field in ["auth_json", "email", "user_id", "upstream_provider", "proxy_config_id"] {
            let mut invalid = settings();
            invalid[field] = json!("injected");
            assert!(serde_json::from_value::<GrokBinding>(invalid).is_err());
        }
        let body = || serde_json::from_value::<GrokBinding>(settings()).expect("allowed settings");
        let mut credential = OAuthCredential {
            session: serde_json::from_value(json!({
                "id":"login","provider":"cursor","status":"active",
                "metadata":{"email":"actual@example.test","subject":"fixture-user"},
                "created_at_ms":1,"updated_at_ms":1
            }))
            .expect("session"),
            auth_json: "private-material".into(),
            proxy: None,
        };
        assert!(body().settings(&credential).is_err());
        credential.session.provider = OAuthProvider::Grok;
        let result = body().settings(&credential).ok().expect("grok");
        assert_eq!(result["email"], "actual@example.test");
        assert_eq!(result["request_rpm_limit"], 20);
        assert!(!result.to_string().contains("private-material"));
    }
}

enum AccountSettings {
    Grok(GrokBinding),
    Managed(Value),
}

async fn bind_grok(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(binding): Json<GrokBinding>,
) -> Result<Response, ApiError> {
    authorize(&headers)?;
    create_from_login(&state, &id, AccountSettings::Grok(binding)).await
}

async fn create_managed_account(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> Result<Response, ApiError> {
    authorize(&headers)?;
    create_from_login(&state, &id, AccountSettings::Managed(body)).await
}

async fn create_from_login(
    state: &AdminState,
    id: &str,
    settings: AccountSettings,
) -> Result<Response, ApiError> {
    let _guard = oauth_lock(id).await?;
    let credential = state.credential(id).await?;
    let restricted = matches!(settings, AccountSettings::Grok(_));
    let mut body = match settings {
        AccountSettings::Grok(grok) => grok.settings(&credential)?,
        AccountSettings::Managed(body) => body,
    };
    if credential.session.status != "active"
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
    let mut account = match crate::admin::normalize_new_managed_account(request) {
        Ok(account) => account,
        Err(error) => return Ok(error.into_response()),
    };
    if credential.session.provider == OAuthProvider::Grok {
        // Validation above rejects noncanonical issuers and clients. It also
        // fills defaults missing from old logins. Bind the exact observed
        // credential for the registry's compare-and-set; the Grok transport
        // already applies the same defaults when refreshing such a login.
        account.auth_json.clone_from(&credential.auth_json);
    }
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
    let mut response = Json(if restricted {
        json!({"name":account.name,"oauth_id":id})
    } else {
        json!({"account": account, "oauth_id": id})
    })
    .into_response();
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("private, no-store"),
    );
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
        provider::credential_metadata(&credential.auth_json)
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
    let auth = match provider::refreshed_auth(&credential).await {
        Ok(auth) => auth,
        Err(error) => {
            let _ = state
                .repository
                .save_oauth_observation(
                    &credential,
                    &credential.auth_json,
                    &credential.session.metadata,
                    Some(provider::check_error_code(&error)),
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
    let result = provider::inspect(&credential, &auth).await;
    let (metadata, error) = match result {
        Ok(metadata) => (metadata, None),
        Err(error) => (
            credential.session.metadata.clone(),
            Some(provider::check_error_code(&error)),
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
    let provider = "cursor";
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
