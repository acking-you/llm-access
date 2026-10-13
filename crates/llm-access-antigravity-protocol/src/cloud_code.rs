//! Shared IDE control-plane contract for discovery and generation routing.
use axum::http::StatusCode;
use serde_json::{Value, json};

pub(crate) const IDE_VERSION: &str = "2.5.5";
pub(crate) const CONTROL_BASE: &str = "https://cloudcode-pa.googleapis.com/v1internal";
pub(crate) const CONSUMER_BASE: &str = "https://daily-cloudcode-pa.googleapis.com/v1internal";
pub(crate) type Error = (StatusCode, String);

pub(crate) fn user_agent() -> String {
    let arch = match std::env::consts::ARCH {
        "x86_64" => "x64",
        "aarch64" => "arm64",
        other => other,
    };
    format!("antigravity/{IDE_VERSION} {}/{arch}", std::env::consts::OS)
}

pub(crate) struct CloudCodeSession {
    pub project: Option<String>,
    pub generation_base: &'static str,
    pub load_response: Value,
}
impl CloudCodeSession {
    pub fn from_load_response(value: Value) -> Self {
        Self {
            project: value["cloudaicompanionProject"]
                .as_str()
                .filter(|project| !project.is_empty())
                .map(str::to_owned),
            generation_base: if value["paidTier"]["usesGcpTos"].as_bool() == Some(true) {
                CONTROL_BASE
            } else {
                CONSUMER_BASE
            },
            load_response: value,
        }
    }
    pub fn catalog_request(&self) -> Value {
        self.project
            .as_ref()
            .map_or_else(|| json!({}), |project| json!({"project":project}))
    }
}

pub(crate) async fn post_json(
    client: &reqwest::Client,
    endpoint: &str,
    token: &str,
    body: &Value,
) -> Result<Value, Error> {
    let response = client
        .post(endpoint)
        .bearer_auth(token)
        .header("user-agent", user_agent())
        .json(body)
        .send()
        .await
        .map_err(|error| (StatusCode::BAD_GATEWAY, error.to_string()))?;
    let status = response.status();
    if !status.is_success() {
        return Err((status, response.text().await.unwrap_or_default()));
    }
    response
        .json()
        .await
        .map_err(|error| (StatusCode::BAD_GATEWAY, error.to_string()))
}

pub(crate) async fn fetch_project(
    client: &reqwest::Client,
    token: &str,
) -> Result<CloudCodeSession, Error> {
    load_at(client, token, &format!("{CONTROL_BASE}:loadCodeAssist")).await
}
async fn load_at(
    client: &reqwest::Client,
    token: &str,
    endpoint: &str,
) -> Result<CloudCodeSession, Error> {
    let body = json!({"metadata":{"ideType":"ANTIGRAVITY","ideName":"antigravity","ideVersion":IDE_VERSION}});
    let mut value = post_json(client, endpoint, token, &body).await?;
    // IDE cloudCodeMainService reloads once while paid-tier provisioning settles.
    // A failed RPC stays a failure; it must not change account or endpoint here.
    if value.get("paidTier").is_none_or(Value::is_null)
        && value["cloudaicompanionProject"].as_str() != Some("")
    {
        value = post_json(client, endpoint, token, &body).await?;
    }
    Ok(CloudCodeSession::from_load_response(value))
}

pub(crate) async fn fetch_models(
    client: &reqwest::Client,
    token: &str,
    session: &CloudCodeSession,
) -> Result<Value, Error> {
    post_json(
        client,
        &format!("{}:fetchAvailableModels", session.generation_base),
        token,
        &session.catalog_request(),
    )
    .await
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use axum::{Json, Router, routing::post};

    use super::*;

    #[test]
    fn catalog_and_generation_share_the_loaded_entitlement() {
        for (tier, expected) in [
            (json!({"usesGcpTos":true}), CONTROL_BASE),
            (json!({}), CONSUMER_BASE),
            (Value::Null, CONSUMER_BASE),
        ] {
            let s = CloudCodeSession::from_load_response(
                json!({"paidTier":tier,"cloudaicompanionProject":"p"}),
            );
            assert_eq!(s.generation_base, expected);
            assert_eq!(s.catalog_request(), json!({"project":"p"}));
        }
        let s = CloudCodeSession::from_load_response(json!({"cloudaicompanionProject":""}));
        assert_eq!(s.project, None);
        assert_eq!(s.catalog_request(), json!({}));
    }

    #[tokio::test]
    async fn provisioning_reload_retains_metadata_and_does_not_retry_errors() {
        for status in [StatusCode::OK, StatusCode::FORBIDDEN, StatusCode::TOO_MANY_REQUESTS] {
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = calls.clone();
            let app = Router::new().route("/load", post(move |headers: axum::http::HeaderMap, Json(body): Json<Value>| {
                let n = seen.fetch_add(1, Ordering::SeqCst);
                async move {
                    assert_eq!(headers["authorization"], "Bearer fixture");
                    assert_eq!(headers["user-agent"], user_agent());
                    assert_eq!(body["metadata"], json!({"ideType":"ANTIGRAVITY","ideName":"antigravity","ideVersion":IDE_VERSION}));
                    (status, Json(if n == 0 { json!({"cloudaicompanionProject":"p"}) } else { json!({"cloudaicompanionProject":"p","paidTier":{"usesGcpTos":true}}) }))
                }
            }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/load", listener.local_addr().unwrap());
            let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let client = reqwest::Client::builder().no_proxy().build().unwrap();
            let result = load_at(&client, "fixture", &url).await;
            if status == StatusCode::OK {
                assert_eq!(result.unwrap().generation_base, CONTROL_BASE);
                assert_eq!(calls.load(Ordering::SeqCst), 2);
            } else {
                assert!(matches!(result, Err((s, _)) if s == status));
                assert_eq!(calls.load(Ordering::SeqCst), 1);
            }
            task.abort();
        }
    }
}
