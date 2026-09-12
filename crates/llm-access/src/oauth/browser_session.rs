//! Short-lived, single-use grants from an authenticated console to an OAuth UI.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::Mutex;
use url::{Host, Url};
use uuid::Uuid;

use super::{AdminState, ApiError, ApiResult, authorize};

const LIFETIME: Duration = Duration::from_secs(60);
const MAX_TICKETS: usize = 128;

struct Ticket {
    audience: String,
    expires: Instant,
}

#[derive(Clone, Default)]
pub(super) struct BrowserSessions(Arc<Mutex<HashMap<Uuid, Ticket>>>);

impl BrowserSessions {
    async fn issue(&self, audience: String, now: Instant) -> Result<Uuid, ApiError> {
        let mut tickets = self.0.lock().await;
        tickets.retain(|_, ticket| ticket.expires > now);
        if tickets.len() >= MAX_TICKETS {
            return Err(ApiError(StatusCode::TOO_MANY_REQUESTS, "管理入口请求过多，请稍后再试"));
        }
        let id = Uuid::new_v4();
        tickets.insert(id, Ticket {
            audience,
            expires: now + LIFETIME,
        });
        Ok(id)
    }

    async fn consume(&self, ticket: &str, audience: &str, now: Instant) -> Result<(), ApiError> {
        let invalid =
            || ApiError(StatusCode::UNAUTHORIZED, "管理入口凭证已失效，请从账号页面重新打开");
        let id = Uuid::parse_str(ticket).map_err(|_| invalid())?;
        let mut tickets = self.0.lock().await;
        tickets.retain(|_, ticket| ticket.expires > now);
        if !tickets
            .get(&id)
            .is_some_and(|ticket| ticket.audience == audience)
        {
            return Err(invalid());
        }
        tickets.remove(&id);
        Ok(())
    }
}

pub(super) fn router() -> Router<AdminState> {
    Router::new()
        .route("/browser-session", post(issue))
        .route("/browser-session/consume", post(consume))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IssueRequest {
    audience: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConsumeRequest {
    ticket: String,
    audience: String,
}

fn audience(raw: &str) -> Result<String, ApiError> {
    let invalid =
        || ApiError(StatusCode::BAD_REQUEST, "OAuth 管理地址必须是 HTTPS 或本机 HTTP origin");
    let url = Url::parse(raw).map_err(|_| invalid())?;
    let local = match url.host() {
        Some(Host::Domain("localhost")) => true,
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    if (url.scheme() != "https" && !(url.scheme() == "http" && local))
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid());
    }
    Ok(url.origin().ascii_serialization())
}

async fn issue(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Json(body): Json<IssueRequest>,
) -> Result<Response, ApiError> {
    authorize(&headers)?;
    let ticket = state
        .browser_sessions
        .issue(audience(&body.audience)?, Instant::now())
        .await?;
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({ "ticket": ticket.to_string(), "expires_in": LIFETIME.as_secs() })),
    )
        .into_response())
}

async fn consume(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Json(body): Json<ConsumeRequest>,
) -> ApiResult {
    authorize(&headers)?;
    state
        .browser_sessions
        .consume(&body.ticket, &audience(&body.audience)?, Instant::now())
        .await?;
    Ok(Json(json!({ "ok": true })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn grants_are_bound_to_the_manager_expire_and_can_only_be_consumed_once() {
        let sessions = BrowserSessions::default();
        let now = Instant::now();
        let origin = "http://127.0.0.1:19194";
        let id = sessions
            .issue(origin.into(), now)
            .await
            .unwrap_or_else(|_| panic!("issue"));
        assert!(
            sessions
                .consume(&id.to_string(), "https://other.example", now)
                .await
                .is_err()
        );
        let ticket = id.to_string();
        let (first, second) = tokio::join!(
            sessions.consume(&ticket, origin, now),
            sessions.consume(&ticket, origin, now),
        );
        assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
        let id = sessions
            .issue(origin.into(), now)
            .await
            .unwrap_or_else(|_| panic!("issue"));
        assert!(
            sessions
                .consume(&id.to_string(), origin, now + LIFETIME)
                .await
                .is_err()
        );
        assert!(sessions.consume("invalid", origin, now).await.is_err());
    }

    #[tokio::test]
    async fn abandoned_grants_are_bounded_and_unsafe_audiences_are_rejected() {
        let sessions = BrowserSessions::default();
        let now = Instant::now();
        for _ in 0..MAX_TICKETS {
            assert!(
                sessions
                    .issue("https://oauth.example".into(), now)
                    .await
                    .is_ok()
            );
        }
        assert!(
            sessions
                .issue("https://oauth.example".into(), now)
                .await
                .is_err()
        );
        assert!(
            sessions
                .issue("https://oauth.example".into(), now + LIFETIME)
                .await
                .is_ok()
        );
        for raw in [
            "https://user:secret@oauth.example",
            "http://public.example",
            "javascript:alert(1)",
            "https://oauth.example/path",
            "https://oauth.example/#key=bad",
        ] {
            assert!(audience(raw).is_err());
        }
        assert_eq!(
            audience("https://oauth.example:443/").ok().as_deref(),
            Some("https://oauth.example")
        );
        assert!(audience("http://127.0.0.1:19194").is_ok());
    }
}
