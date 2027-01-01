use std::{sync::Arc, time::Duration};

use futures_util::StreamExt;
use http::StatusCode;
use llm_access_core::{store::ProviderProxyConfig, usage::UsageUpstreamRequest};

const DEFAULT_BASE_URL: &str = "https://cli-chat-proxy.grok.com/v1";
const MAX_BUFFERED_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

/// Shared CLI identity for inference and account metadata. Keep the User-Agent
/// version tied to the same configured version used by the proxy's version
/// gate.
pub(crate) fn cli_request_headers(
    request: reqwest::RequestBuilder,
    access_token: &str,
    client_version: &str,
) -> reqwest::RequestBuilder {
    let arch = match std::env::consts::ARCH {
        "arm64" => "aarch64",
        arch => arch,
    };
    request
        .bearer_auth(access_token)
        .header("x-xai-token-auth", "xai-grok-cli")
        .header("x-grok-client-identifier", "grok-shell")
        .header("x-grok-client-version", client_version)
        .header("x-grok-client-mode", "interactive")
        .header(
            "user-agent",
            format!("grok-shell/{client_version} ({}; {arch})", std::env::consts::OS),
        )
}

pub struct GrokClient {
    client: Arc<reqwest::Client>,
    url: String,
    client_version: String,
    headers_timeout: Option<Duration>,
    streaming: bool,
}

pub struct GrokResponse {
    response: reqwest::Response,
}
pub struct GrokError {
    pub status: StatusCode,
    pub retry_after: Option<String>,
    pub should_retry: Option<bool>,
    pub message: String,
}

impl GrokError {
    pub fn authentication(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            retry_after: None,
            should_retry: None,
            message: message.into(),
        }
    }

    pub fn unavailable(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            retry_after: None,
            should_retry: None,
            message: message.into(),
        }
    }
}

impl GrokResponse {
    pub fn headers(&self) -> &http::HeaderMap {
        self.response.headers()
    }

    pub fn into_response(self) -> reqwest::Response {
        self.response
    }

    pub fn into_stream(
        self,
    ) -> impl futures_util::Stream<Item = Result<bytes::Bytes, GrokError>> + Send {
        self.response.bytes_stream().map(|chunk| {
            chunk.map_err(|_| GrokError {
                status: StatusCode::BAD_GATEWAY,
                retry_after: None,
                should_retry: None,
                message: "Grok upstream stream failed".into(),
            })
        })
    }

    pub async fn into_bytes(self) -> Result<Vec<u8>, GrokError> {
        let mut stream = self.into_stream();
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            if bytes.len().saturating_add(chunk.len()) > MAX_BUFFERED_RESPONSE_BYTES {
                return Err(GrokError {
                    status: StatusCode::BAD_GATEWAY,
                    retry_after: None,
                    should_retry: None,
                    message: "Grok upstream response exceeds the size limit".into(),
                });
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }
}

impl GrokClient {
    pub fn new(
        base_url: String,
        client_version: String,
        proxy: Option<&ProviderProxyConfig>,
    ) -> anyhow::Result<Self> {
        let builder = reqwest::Client::builder()
            // Only explicitly admitted attempts may replay a model request.
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(8)
            .tcp_keepalive(Duration::from_secs(30));
        let client = Arc::new(
            llm_access_support::provider_http::apply_provider_proxy(builder, proxy)?.build()?,
        );
        Ok(Self::with_shared(url_for(base_url)?, client_version, client))
    }

    fn with_shared(url: String, client_version: String, client: Arc<reqwest::Client>) -> Self {
        Self {
            client,
            url,
            client_version,
            headers_timeout: None,
            streaming: true,
        }
    }

    pub(crate) fn with_headers_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.headers_timeout = timeout;
        self
    }

    pub(crate) fn with_streaming(mut self, streaming: bool) -> Self {
        self.streaming = streaming;
        self
    }

    pub async fn post_bytes_with_headers(
        &self,
        access_token: &str,
        body: &[u8],
        extra_headers: &[(String, String)],
    ) -> Result<GrokResponse, GrokError> {
        self.post_admitted(access_token, body, extra_headers, &())
            .await
    }

    pub(super) async fn post_admitted(
        &self,
        access_token: &str,
        body: &[u8],
        extra_headers: &[(String, String)],
        lease: &dyn crate::provider::ManagedRequestLease,
    ) -> Result<GrokResponse, GrokError> {
        let response = self
            .attempt(access_token, body, extra_headers, lease)
            .await?;
        Ok(GrokResponse {
            response,
        })
    }

    /// Build the redacted metadata view from the same request builder used by
    /// the live transport.
    pub fn usage_request(
        &self,
        extra_headers: &[(String, String)],
    ) -> anyhow::Result<UsageUpstreamRequest> {
        let request = self.request_builder("<redacted>", extra_headers).build()?;
        Ok(UsageUpstreamRequest::from_http_request(
            request.method().as_str(),
            request.url(),
            request.headers(),
        ))
    }

    async fn attempt(
        &self,
        access: &str,
        body: &[u8],
        extra_headers: &[(String, String)],
        lease: &dyn crate::provider::ManagedRequestLease,
    ) -> Result<reqwest::Response, GrokError> {
        let request = self
            .request_builder(access, extra_headers)
            .body(body.to_vec())
            .build()
            .map_err(|_| GrokError::unavailable("Invalid Grok request headers"))?;
        lease.begin_upstream().map_err(super::pool_error)?;
        let send = self.client.execute(request);
        let response = if let Some(timeout) = self.headers_timeout {
            tokio::time::timeout(timeout, send)
                .await
                .map_err(|_| GrokError {
                    status: StatusCode::GATEWAY_TIMEOUT,
                    retry_after: None,
                    should_retry: None,
                    message: "Grok upstream HTTP headers timed out".into(),
                })?
        } else {
            send.await
        };
        let response = response.map_err(|error| GrokError {
            // Once sending may have begun, another account/transport can
            // duplicate a Run. Only a failed connection is safe to replay.
            status: if error.is_connect() { StatusCode::BAD_GATEWAY } else { StatusCode::CONFLICT },
            retry_after: None,
            should_retry: None,
            message: if error.is_connect() {
                "Grok upstream connect failed"
            } else {
                "Grok upstream request acceptance is ambiguous"
            }
            .into(),
        })?;
        let status = response.status();
        if !status.is_success() {
            let retry_after = response
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let should_retry = response
                .headers()
                .get("x-should-retry")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| {
                    if value.eq_ignore_ascii_case("true") {
                        Some(true)
                    } else if value.eq_ignore_ascii_case("false") {
                        Some(false)
                    } else {
                        None
                    }
                });
            let (body, _) = read_rejected_body(response, 64 * 1024).await;
            let fallback = if status == StatusCode::UNAUTHORIZED {
                "Grok upstream rejected the managed credential"
            } else {
                "Grok upstream rejected the request"
            };
            return Err(GrokError {
                status,
                retry_after,
                should_retry,
                message: extract_upstream_error_message(&body, fallback),
            });
        }
        Ok(response)
    }

    fn request_builder(
        &self,
        access: &str,
        extra_headers: &[(String, String)],
    ) -> reqwest::RequestBuilder {
        let mut request =
            cli_request_headers(self.client.post(&self.url), access, &self.client_version)
                .header(
                    "accept",
                    if self.streaming { "text/event-stream" } else { "application/json" },
                )
                .header("content-type", "application/json")
                .header("x-authenticateresponse", "authenticate-response");
        for (name, value) in extra_headers {
            if super::is_passthrough_request_header(name) {
                request = request.header(name.as_str(), value.as_str());
            }
        }
        request
    }
}

pub fn extract_upstream_error_message(body: &[u8], fallback: &str) -> String {
    let parsed = serde_json::from_slice::<serde_json::Value>(body).ok();
    let raw = parsed
        .as_ref()
        .and_then(|value| {
            value
                .pointer("/error/message")
                .or_else(|| value.pointer("/response/error/message"))
                .or_else(|| value.get("message"))
                .or_else(|| value.get("error").filter(|error| error.is_string()))
                .and_then(serde_json::Value::as_str)
        })
        .unwrap_or(fallback);
    sanitize_error_message(raw)
}

/// Returns whether an upstream Grok error indicates that the prompt exceeded
/// the model's usable context or compaction budget.
pub fn is_context_window_overflow(value: &str) -> bool {
    let value = value.to_ascii_lowercase();
    let matched = [
        "context window",
        "context length",
        "prompt is too long",
        "prompt too long",
        "too long for this model",
        "maximum prompt length",
        "input is too long",
        "input too long",
        "too many tokens",
        "token limit exceeded",
        "maximum context",
        "max context",
        "maximum number of tokens",
        "exceeds context",
        "context overflow",
        "compaction failed",
        "context_length_exceeded",
        "context_window_exceeded",
        "prompt_too_long",
        "too_many_tokens",
        "compaction_failed",
    ]
    .iter()
    .any(|needle| value.contains(needle));
    matched || (value.contains("current message") && value.contains("exceeds budget"))
}

pub(crate) fn sanitize_error_message(raw: &str) -> String {
    let truncated: String = raw.chars().take(512).collect();
    let mut out = String::new();
    let mut words = truncated.split_whitespace().peekable();
    while let Some(word) = words.next() {
        if !out.is_empty() {
            out.push(' ');
        }
        if word.eq_ignore_ascii_case("bearer")
            && let Some(next) = words.peek()
            && looks_like_secret(next)
        {
            out.push_str("Bearer [redacted]");
            words.next();
            continue;
        }
        if looks_like_secret(word) {
            out.push_str("[redacted]");
            continue;
        }
        out.push_str(word);
    }
    if out.is_empty() { "Grok upstream rejected the request".into() } else { out }
}

fn looks_like_secret(token: &str) -> bool {
    let trimmed =
        token.trim_matches(|ch: char| !ch.is_ascii_alphanumeric() && ch != '-' && ch != '_');
    (trimmed.starts_with("sk-") && trimmed.len() > 8)
        || (trimmed.starts_with("xai-") && trimmed.len() > 12)
        || {
            let mut parts = token.split('.');
            matches!(
                (parts.next(), parts.next(), parts.next(), parts.next()),
                (Some(header), Some(payload), Some(signature), None)
                    if header.starts_with("eyJ") && !payload.is_empty() && !signature.is_empty()
            )
        }
}

async fn read_rejected_body(response: reqwest::Response, limit: usize) -> (Vec<u8>, bool) {
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let Ok(chunk) = chunk else { break };
        let remaining = limit.saturating_sub(body.len());
        if chunk.len() > remaining {
            body.extend_from_slice(&chunk[..remaining]);
            return (body, true);
        }
        body.extend_from_slice(&chunk);
    }
    (body, false)
}

fn url_for(base_url: String) -> anyhow::Result<String> {
    responses_url(&base_url)
}
fn responses_url(base_url: &str) -> anyhow::Result<String> {
    let base_url = if base_url.trim().is_empty() { DEFAULT_BASE_URL } else { base_url.trim() };
    let mut url = reqwest::Url::parse(base_url)?;
    let path = url.path().trim_end_matches('/');
    if !path.ends_with("/responses") {
        url.set_path(&format!("{path}/responses"));
    }
    Ok(url.to_string().trim_end_matches('/').to_string())
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn connect_failure_is_retryable_but_accepted_connection_reset_is_ambiguous() {
        use tokio::io::AsyncReadExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 1024];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            // The request reached the upstream, but no HTTP response exists.
        });
        let client =
            super::GrokClient::new(format!("http://{address}/v1"), "test".into(), None).unwrap();
        let error = client
            .post_bytes_with_headers("fixture", b"{}", &[])
            .await
            .err()
            .unwrap();
        assert_eq!(error.status, http::StatusCode::CONFLICT);
        assert!(error.message.contains("acceptance is ambiguous"));
        server.await.unwrap();
        let error = client
            .post_bytes_with_headers("fixture", b"{}", &[])
            .await
            .err()
            .unwrap();
        assert_eq!(error.status, http::StatusCode::BAD_GATEWAY);
        assert!(error.message.contains("connect failed"));
    }
    #[tokio::test]
    async fn timeout_is_per_account_headers_and_never_cuts_off_the_body() {
        use std::{io, time::Duration};

        use axum::{Router, body::Body, response::IntoResponse, routing::post};
        let app = Router::new()
            .route(
                "/slow",
                post(|| async {
                    tokio::time::sleep(Duration::from_millis(120)).await;
                    "late headers"
                }),
            )
            .route(
                "/body",
                post(|| async {
                    let body = futures_util::stream::once(async {
                        tokio::time::sleep(Duration::from_millis(160)).await;
                        Ok::<_, io::Error>(bytes::Bytes::from_static(b"completed"))
                    });
                    ([("content-type", "text/event-stream")], Body::from_stream(body))
                        .into_response()
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let http = Arc::new(reqwest::Client::builder().no_proxy().build().unwrap());
        let slow =
            GrokClient::with_shared(format!("http://{address}/slow"), "test".into(), http.clone())
                .with_headers_timeout(Some(Duration::from_millis(60)));
        let error = slow
            .post_bytes_with_headers("a", b"{}", &[])
            .await
            .err()
            .unwrap();
        assert_eq!(error.status, http::StatusCode::GATEWAY_TIMEOUT);
        let body = GrokClient::with_shared(format!("http://{address}/body"), "test".into(), http)
            .with_headers_timeout(Some(Duration::from_millis(60)));
        let response = body
            .post_bytes_with_headers("b", b"{}", &[])
            .await
            .unwrap_or_else(|error| panic!("{}", error.message));
        let bytes = response
            .into_bytes()
            .await
            .unwrap_or_else(|error| panic!("{}", error.message));
        assert_eq!(bytes, b"completed");
        server.abort();
    }
    use std::sync::Arc;

    use super::{GrokClient, responses_url};

    #[tokio::test]
    async fn cli_version_gate_and_identity_match_the_actual_inference_request() {
        use axum::{Json, Router, http::HeaderMap, response::IntoResponse, routing::post};

        let app = Router::new().route(
            "/v1/responses",
            post(|headers: HeaderMap, Json(body): Json<serde_json::Value>| async move {
                let version = headers["x-grok-client-version"].to_str().unwrap();
                let parts: Vec<u32> = version
                    .split('.')
                    .map(|part| part.parse().unwrap())
                    .collect();
                if parts.as_slice() < [1, 0, 13].as_slice() {
                    return (
                        http::StatusCode::UPGRADE_REQUIRED,
                        Json(serde_json::json!({"error": format!(
                            "Your Grok CLI version ({version}) is outdated. Please update to version 1.0.13 or later via `grok update` or the installation documentation."
                        )})),
                    )
                        .into_response();
                }
                assert_eq!(headers["authorization"], "Bearer fixture-token");
                assert_eq!(headers["x-xai-token-auth"], "xai-grok-cli");
                assert_eq!(headers["x-grok-client-identifier"], "grok-shell");
                assert_eq!(headers["x-grok-client-mode"], "interactive");
                assert_eq!(headers["x-authenticateresponse"], "authenticate-response");
                assert_eq!(headers["x-grok-session-id"], "fixture-session");
                assert_eq!(body["prompt_cache_key"], "fixture-session");
                assert_eq!(body["store"], false);
                Json(serde_json::json!({
                    "version": version,
                    "user_agent": headers["user-agent"].to_str().unwrap(),
                }))
                .into_response()
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1/responses", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let http = Arc::new(reqwest::Client::builder().no_proxy().build().unwrap());
        let obsolete = GrokClient::with_shared(url.clone(), "0.2.93".into(), http.clone());
        let error = obsolete
            .post_bytes_with_headers("fixture-token", b"{}", &[])
            .await
            .err()
            .unwrap();
        assert_eq!(error.status, http::StatusCode::UPGRADE_REQUIRED);
        assert!(error.message.contains("version (0.2.93) is outdated"));

        // Caller headers cannot downgrade the managed client identity or replace auth.
        let extra = [
            ("x-grok-client-version".into(), "0.2.93".into()),
            ("user-agent".into(), "obsolete-client".into()),
            ("authorization".into(), "Bearer caller-token".into()),
            ("x-grok-client-mode".into(), "caller-mode".into()),
            ("x-grok-session-id".into(), "fixture-session".into()),
        ];
        for version in [crate::config::grok_client_version(), "1.2.3".into()] {
            let client = GrokClient::with_shared(url.clone(), version.clone(), http.clone());
            let response = client
                .post_bytes_with_headers(
                    "fixture-token",
                    br#"{"model":"grok-4.7","input":[],"store":false,"prompt_cache_key":"fixture-session"}"#,
                    &extra,
                )
                .await
                .unwrap_or_else(|error| panic!("{}", error.message));
            let body: serde_json::Value = response.into_response().json().await.unwrap();
            assert_eq!(body["version"], version);
            assert!(
                body["user_agent"]
                    .as_str()
                    .unwrap()
                    .starts_with(&format!("grok-shell/{version} ("))
            );
        }
        server.abort();
    }

    #[test]
    fn oauth_validation_string_error_is_not_hidden() {
        assert_eq!(
            super::extract_upstream_error_message(
                br#"{"error":"tool_choice did not match ModelToolChoice"}"#,
                "fallback"
            ),
            "tool_choice did not match ModelToolChoice"
        );
    }

    #[test]
    fn responses_url_appends_responses_to_base_path() {
        assert_eq!(
            responses_url("http://127.0.0.1:8080/v1").unwrap(),
            "http://127.0.0.1:8080/v1/responses"
        );
    }
    #[test]
    fn responses_url_preserves_responses_endpoint() {
        assert_eq!(
            responses_url("https://example.com/custom/responses/").unwrap(),
            "https://example.com/custom/responses"
        );
    }
    #[test]
    fn responses_url_rejects_invalid_url() {
        assert!(responses_url(":invalid").is_err());
    }

    #[test]
    fn usage_request_uses_live_endpoint_and_redacts_authorization() {
        let client = GrokClient::with_shared(
            "https://cli-chat-proxy.grok.com/v1/responses".into(),
            "1.2.3".into(),
            Arc::new(reqwest::Client::new()),
        );

        let request = client.usage_request(&[]).expect("usage request");

        assert_eq!(request.method.as_deref(), Some("POST"));
        assert_eq!(request.url.as_deref(), Some("https://cli-chat-proxy.grok.com/v1/responses"));
        let headers: serde_json::Value =
            serde_json::from_str(request.headers_json.as_deref().expect("headers"))
                .expect("valid headers JSON");
        assert_eq!(headers["authorization"][0], "<redacted>");
        assert_eq!(headers["content-type"][0], "application/json");
        assert_eq!(headers["x-grok-client-version"][0], "1.2.3");
        assert_eq!(headers["x-grok-client-mode"][0], "interactive");
        assert_eq!(headers["x-authenticateresponse"][0], "authenticate-response");
        assert!(
            headers["user-agent"][0]
                .as_str()
                .unwrap()
                .starts_with("grok-shell/1.2.3 (")
        );
    }
}
