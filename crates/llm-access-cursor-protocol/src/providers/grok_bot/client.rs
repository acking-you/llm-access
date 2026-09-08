//! Grok Bot's HTTP/1.1 Connect transport, using the shared account policy.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use anyhow::{Context, bail};
use bytes::Bytes;
use futures_util::StreamExt;
use llm_access_core::{store::CursorUpstream, usage::UsageUpstreamRequest};
use prost::Message;
use serde_json::{Value, json};

use crate::{
    provider::{CursorCredential, RequestContext},
    providers::cursor::{auth, connect, identity},
};

static NEXT_ACCOUNT: AtomicU64 = AtomicU64::new(0);
pub const INFERENCE_PATH: &str = "/aiserver.v1.InferenceService/Stream";
pub const MAX_FRAME: usize = 8 * 1024 * 1024;
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(300);

pub struct Client {
    client: reqwest::Client,
    base: String,
    pub credential: CursorCredential,
}

impl Client {
    pub fn new(base: &str, credential: CursorCredential) -> anyhow::Result<Self> {
        let builder = reqwest::Client::builder()
            .http1_only()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(15))
            .tcp_keepalive(Duration::from_secs(30));
        let client = llm_access_support::provider_http::apply_provider_proxy(
            builder,
            credential.proxy.as_ref(),
        )?
        .build()?;
        Ok(Self {
            client,
            base: base.trim_end_matches('/').into(),
            credential,
        })
    }

    fn builder(&self, path: &str, req_id: &str) -> reqwest::RequestBuilder {
        // Stable across token refreshes and isolated between managed accounts.
        let machine = auth::cursor_account_digest(&self.credential.access_token);
        let mut builder = self
            .client
            .post(format!("{}{path}", self.base))
            .bearer_auth(&self.credential.access_token)
            .header("connect-protocol-version", "1")
            .header("x-cursor-client-type", "sand")
            .header("x-cursor-client-version", "0.30.0")
            .header("x-sand-box-namespace", "prod")
            .header("x-cursor-checksum", identity::build_cursor_checksum(&machine, None))
            .header("x-ghost-mode", "true")
            .header("x-request-id", req_id)
            .header("user-agent", "connect-es/1.6.1");
        if let Some(team) = self.credential.selected_team_id {
            builder = builder.header("x-cursor-team-id", team.to_string());
        }
        builder
    }

    pub async fn inference(
        &self,
        payload: &super::proto::StreamRequest,
        ctx: &RequestContext,
    ) -> anyhow::Result<reqwest::Response> {
        let request = self
            .builder(INFERENCE_PATH, &ctx.req_id)
            .header("content-type", "application/connect+proto")
            .header("connect-accept-encoding", "gzip")
            .body(connect::encode_connect_frame(payload.encode_to_vec(), 0))
            .build()?;
        if let Some(monitor) = &ctx.monitor {
            monitor.upstream_request_resolved(
                &ctx.req_id,
                UsageUpstreamRequest::from_http_request(
                    request.method().as_str(),
                    request.url(),
                    request.headers(),
                ),
                None,
            );
        }
        let response = tokio::time::timeout(Duration::from_secs(120), self.client.execute(request))
            .await
            .context("Grok Bot response headers timed out")??;
        if let Some(monitor) = &ctx.monitor {
            monitor.upstream_headers_received(&ctx.req_id);
        }
        Ok(response)
    }

    pub async fn unary(
        &self,
        service: &str,
        method: &str,
        body: Value,
        ctx: &RequestContext,
    ) -> anyhow::Result<Value> {
        let request = self
            .builder(&format!("/{service}/{method}"), &ctx.req_id)
            .json(&body)
            .build()?;
        let response = tokio::time::timeout(Duration::from_secs(60), self.client.execute(request))
            .await
            .context("Grok Bot tool timed out")??;
        let status = response.status();
        if !status.is_success() {
            bail!("Grok Bot {method} returned HTTP {}", status.as_u16());
        }
        let bytes = limited_bytes(response, MAX_FRAME).await?;
        serde_json::from_slice(&bytes).context("Invalid Grok Bot tool response")
    }
}

/// Select through the existing account pool and retain its permit. Only
/// pre-stream failures may move to another account; hosted tools stay pinned.
pub async fn open(
    base: &str,
    payload: &super::proto::StreamRequest,
    ctx: &RequestContext,
) -> anyhow::Result<(Client, reqwest::Response)> {
    let managed = ctx
        .managed_cursor
        .as_ref()
        .context("Grok Bot requires a managed OAuth account")?;
    let mut candidates = managed.candidates(CursorUpstream::GrokBot);
    if candidates.len() > 1 {
        let offset = NEXT_ACCOUNT.fetch_add(1, Ordering::Relaxed) as usize % candidates.len();
        candidates.rotate_left(offset);
    }
    let mut selected = false;
    let mut last_error = anyhow::Error::new(UpstreamStatus {
        status: 503,
        message: "No eligible Grok Bot OAuth account for this key".into(),
        retry_after: None,
    });
    for credential in candidates.into_iter().take(3) {
        let selection = if selected {
            managed.select_failover(credential, 2)
        } else {
            managed.select_initial(credential).map(Some)
        };
        let selection = match selection {
            Ok(Some(s)) => s,
            Ok(None) => continue,
            Err(e) => {
                last_error = pool_error(e);
                continue;
            },
        };
        selected = true;
        if let Some(monitor) = &ctx.monitor {
            monitor.account_selected(&ctx.req_id, &selection.credential.account_name);
        }
        let mut credential = selection.credential;
        let mut refreshed = false;
        if crate::managed_auth::credential_needs_refresh(&credential) {
            match managed.refresh_current(&credential.access_token).await {
                Ok(Some(rotated)) => credential = rotated,
                Ok(None) => {
                    last_error = anyhow::Error::new(UpstreamStatus {
                        status: 401,
                        message: "Grok Bot OAuth has expired and cannot be refreshed".into(),
                        retry_after: None,
                    });
                    continue;
                },
                Err(error) => {
                    last_error = pool_error(error);
                    continue;
                },
            }
            refreshed = true;
        }
        let mut client = Client::new(base, credential)?;
        loop {
            let response = client.inference(payload, ctx).await?;
            let status = response.status();
            if status.is_success() {
                if !response
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|v| v.starts_with("application/connect+proto"))
                {
                    bail!("Grok Bot returned an unexpected content type");
                }
                return Ok((client, response));
            }
            if status == reqwest::StatusCode::UNAUTHORIZED && !refreshed {
                let rotated = managed
                    .refresh_current(&client.credential.access_token)
                    .await
                    .map_err(pool_error)?;
                if let Some(rotated) = rotated {
                    client.credential = rotated;
                    refreshed = true;
                    if let Some(monitor) = &ctx.monitor {
                        monitor.same_account_retry(&ctx.req_id, "oauth_401_refresh");
                    }
                    continue;
                }
            }
            let retry_after = response.headers().get(http::header::RETRY_AFTER).cloned();
            let message =
                String::from_utf8_lossy(&limited_bytes(response, 64 * 1024).await?).into_owned();
            let safe = crate::providers::grok::client::sanitize_error_message(&message);
            last_error = anyhow::Error::new(UpstreamStatus {
                status: status.as_u16(),
                message: safe,
                retry_after,
            });
            if !matches!(status.as_u16(), 401 | 402 | 403 | 429 | 500..=599) {
                return Err(last_error);
            }
            break;
        }
    }
    Err(last_error)
}

#[derive(Debug)]
pub struct UpstreamStatus {
    pub status: u16,
    pub message: String,
    pub retry_after: Option<http::HeaderValue>,
}
fn pool_error(error: crate::provider::CursorAccountPoolError) -> anyhow::Error {
    anyhow::Error::new(UpstreamStatus {
        status: error.status,
        message: error.message,
        retry_after: error
            .retry_after_secs
            .and_then(|n| n.to_string().parse().ok()),
    })
}
impl std::fmt::Display for UpstreamStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Grok Bot returned HTTP {}: {}", self.status, self.message)
    }
}
impl std::error::Error for UpstreamStatus {}

pub async fn limited_bytes(response: reqwest::Response, limit: usize) -> anyhow::Result<Bytes> {
    let mut stream = response.bytes_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = tokio::time::timeout(IDLE_TIMEOUT, stream.next())
        .await
        .context("Grok Bot read timed out")?
    {
        let chunk = chunk?;
        if bytes.len().saturating_add(chunk.len()) > limit {
            bail!("Grok Bot response exceeds size limit");
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(bytes))
}

pub fn usage_details(
    usage: &crate::providers::cursor::usage::CursorUsage,
    searches: u64,
    fetches: u64,
) -> Value {
    json!({"source":"grok_bot_inference", "tokens":usage, "server_tool_use":{"web_search_requests":searches,"web_fetch_requests":fetches}})
}
