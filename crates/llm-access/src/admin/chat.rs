//! Private, text-only Kiro console. The UI chooses an ID, never receives a
//! bearer credential and cannot specify a target, tool or upstream header.
use axum::{
    extract::FromRequest,
    http::{header, HeaderValue, Request},
};

use super::*;

#[derive(Serialize)]
struct Choice {
    id: String,
    name: String,
    reviewer: bool,
    available: bool,
}

fn choices(keys: &[core_store::AdminKey], shared: Option<&str>) -> Vec<Choice> {
    let reviewers: HashSet<_> = shared
        .into_iter()
        .chain(
            keys.iter()
                .filter_map(|k| k.fallback.review_kiro_key_id.as_deref()),
        )
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .collect();
    let mut items = keys
        .iter()
        .filter(|k| enabled(k))
        .map(|key| Choice {
            id: key.id.clone(),
            name: key.name.clone(),
            reviewer: reviewers.contains(key.id.as_str()),
            available: key.remaining_billable > 0,
        })
        .collect::<Vec<_>>();
    items.sort_by(|a, b| {
        a.reviewer
            .cmp(&b.reviewer)
            .then_with(|| a.name.cmp(&b.name))
            .then_with(|| a.id.cmp(&b.id))
    });
    items
}

fn enabled(key: &core_store::AdminKey) -> bool {
    key.provider_type == PROVIDER_KIRO
        && key.status == KEY_STATUS_ACTIVE
        && !key.secret.trim().is_empty()
}

fn authorize(headers: &HeaderMap) -> Result<(), AdminHttpError> {
    ensure_admin_access(headers)?;
    // The embedded console checks the incoming origin and strips it before
    // proxying. Direct browser traffic must be same-origin as well.
    if headers
        .get("sec-fetch-site")
        .is_some_and(|v| v != "same-origin" && v != "none")
    {
        return Err(forbidden("Cross-site chat request rejected"));
    }
    if let Some(origin) = headers.get(header::ORIGIN) {
        let host = headers
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        if host.is_empty()
            || (origin != format!("https://{host}").as_str()
                && origin != format!("http://{host}").as_str())
        {
            return Err(forbidden("Chat origin rejected"));
        }
    }
    Ok(())
}

fn private(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    response
}

pub(crate) async fn chat_keys(
    State(state): State<HttpState>,
    headers: HeaderMap,
) -> Result<Response, AdminHttpError> {
    authorize(&headers)?;
    let keys = state
        .admin_key_store
        .list_admin_keys()
        .await
        .map_err(|_| internal_error("Failed to load chat keys"))?;
    let config = state
        .admin_config_store
        .get_admin_runtime_config()
        .await
        .map_err(|_| internal_error("Failed to read reviewer"))?;
    Ok(private(Json(choices(&keys, config.kiro_review_key_id.as_deref())).into_response()))
}

async fn selected(state: &HttpState, id: &str) -> Result<core_store::AdminKey, AdminHttpError> {
    if id.is_empty() || id.len() > 256 || id.trim() != id || id.chars().any(char::is_control) {
        return Err(bad_request("Invalid key ID"));
    }
    state
        .admin_key_store
        .get_admin_key(id)
        .await
        .map_err(|_| internal_error("Failed to resolve key"))?
        .filter(|k| k.id == id && enabled(k) && k.remaining_billable > 0)
        .ok_or_else(|| forbidden("Key unavailable or quota exhausted"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KeySelection {
    key_id: String,
}

async fn parse<T: serde::de::DeserializeOwned>(
    state: &HttpState,
    request: Request<Body>,
) -> Result<T, AdminHttpError> {
    authorize(request.headers())?;
    Json::<T>::from_request(request, state)
        .await
        .map(|Json(v)| v)
        .map_err(|_| bad_request("Expected a bounded JSON chat request"))
}

pub(crate) async fn chat_models(
    State(state): State<HttpState>,
    request: Request<Body>,
) -> Result<Response, AdminHttpError> {
    let selection: KeySelection = parse(&state, request).await?;
    let key = selected(&state, &selection.key_id).await?;
    let authenticated = state
        .provider_state
        .authenticate_bearer_secret(&key.secret)
        .await
        .map_err(|_| internal_error("Failed to validate key"))?
        .filter(|value| value.key_id == key.id)
        .ok_or_else(|| forbidden("Key unavailable"))?;
    let value = state
        .provider_state
        .console_catalog(&authenticated)
        .await
        .map_err(|_| internal_error("Failed to read model catalog"))?;
    Ok(private(Json(value).into_response()))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Message {
    role: String,
    content: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Turn {
    key_id: String,
    model: String,
    messages: Vec<Message>,
}

impl Turn {
    fn valid(&self) -> bool {
        !self.model.is_empty()
            && self.model.len() <= 180
            && self
                .model
                .bytes()
                .all(|v| v.is_ascii_alphanumeric() || b"/._:+-".contains(&v))
            && self.messages.len() <= 127
            && self.messages.len() % 2 == 1
            && self.messages.iter().enumerate().all(|(i, message)| {
                message.role == if i % 2 == 0 { "user" } else { "assistant" }
                    && !message.content.trim().is_empty()
            })
    }

    fn request(self, secret: &str) -> Result<Request<Body>, AdminHttpError> {
        if !self.valid() {
            return Err(bad_request("Invalid model or messages"));
        }
        let mut credential = HeaderValue::from_str(secret)
            .map_err(|_| internal_error("Invalid key configuration"))?;
        credential.set_sensitive(true);
        let data = serde_json::to_vec(&serde_json::json!({
            "model": self.model, "messages": self.messages, "max_tokens": 8192, "stream": true,
        }))
        .map_err(|_| internal_error("Failed to encode messages"))?;
        Request::post("/v1/messages")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CONTENT_LENGTH, data.len())
            .header(header::ACCEPT, "text/event-stream")
            .header(header::USER_AGENT, "llm-access-console")
            .header("anthropic-version", "2023-06-01")
            .header("x-api-key", credential)
            .extension(provider::ConsoleKey(self.key_id))
            .body(Body::from(data))
            .map_err(|_| internal_error("Failed to prepare chat"))
    }
}

pub(crate) async fn chat_turn(
    State(state): State<HttpState>,
    request: Request<Body>,
) -> Result<Response, AdminHttpError> {
    let turn: Turn = parse(&state, request).await?;
    let key = selected(&state, &turn.key_id).await?;
    let request = turn.request(&key.secret)?;
    let response = provider::provider_entry(state.provider_state, request).await;
    let (mut parts, body) = response.into_parts();
    let mut headers = HeaderMap::new();
    for name in ["content-type", "retry-after", "x-llm-usage-id"] {
        if let Some(value) = parts.headers.remove(name) {
            headers.insert(name, value);
        }
    }
    headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
    parts.headers = headers;
    Ok(private(Response::from_parts(parts, body)))
}

#[cfg(test)]
pub(crate) fn fixture_turn(key_id: &str, secret: &str) -> Request<Body> {
    Turn {
        key_id: key_id.into(),
        model: "claude-opus-5.5".into(),
        messages: vec![Message {
            role: "user".into(),
            content: "A synthetic console-chat-fixture only".into(),
        }],
    }
    .request(secret)
    .expect("test turn")
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn chat_key_projection_never_serializes_credentials_and_marks_review_links() {
        let mut key = super::super::tests::sample_kiro_key(None);
        let mut keys = vec![key.clone()];
        key.id = "disabled".into();
        key.status = "disabled".into();
        keys.push(key.clone());
        key.id = "review".into();
        key.status = KEY_STATUS_ACTIVE.into();
        key.remaining_billable = 0;
        keys.push(key.clone());
        key.id = "alternate".into();
        keys.push(key.clone());
        key.id = "foreign".into();
        key.provider_type = "cursor".into();
        key.fallback.review_kiro_key_id = Some("alternate".into());
        keys.push(key);
        let items =
            serde_json::to_value(choices(&keys, Some("review"))).expect("serialize choices");
        let raw = items.to_string();
        for hidden in ["sk-test", "hash-test", "secret", "key_hash", "foreign", "disabled"] {
            assert!(!raw.contains(hidden));
        }
        assert_eq!(items.as_array().expect("key list").len(), 3);
        assert_eq!(items[0]["reviewer"], false);
        assert_eq!(items[1]["reviewer"], true);
        assert_eq!(items[2]["reviewer"], true);
        assert_eq!(items[2]["available"], false);
    }

    #[test]
    fn console_chat_rejects_cross_origin_tools_unpaired_history_and_extra_fields() {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, HeaderValue::from_static("localhost"));
        assert!(authorize(&headers).is_ok());
        headers.insert(header::ORIGIN, HeaderValue::from_static("https://outside.invalid"));
        assert!(authorize(&headers).is_err());
        headers.remove(header::ORIGIN);
        headers.insert("sec-fetch-site", HeaderValue::from_static("cross-site"));
        assert!(authorize(&headers).is_err());
        let request = fixture_turn("one", "test-secret");
        assert_eq!(request.uri().path(), "/v1/messages");
        assert!(request.headers()["x-api-key"].is_sensitive());
        let data =
            json!({"key_id":"one","model":"gpt-5.6","messages":[{"role":"user","content":"hi"}]});
        for field in ["tools", "system", "endpoint", "secret", "stream", "headers"] {
            let mut body = data.clone();
            body[field] = json!(true);
            assert!(serde_json::from_value::<Turn>(body).is_err());
        }
        for (i, role) in ["user", "assistant", "system", "tool"].iter().enumerate() {
            let mut body = data.clone();
            body["messages"][0]["role"] = json!(role);
            let turn = serde_json::from_value::<Turn>(body).expect("parse fixture");
            assert_eq!(turn.valid(), i == 0);
        }
    }
}
