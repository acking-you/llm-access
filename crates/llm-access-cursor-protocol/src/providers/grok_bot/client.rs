//! Grok Bot's HTTP/1.1 Connect transport, using the shared account policy.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use anyhow::{Context, bail};
use bytes::Bytes;
use futures_util::StreamExt;
use llm_access_core::{store::ManagedAccountProvider, usage::UsageUpstreamRequest};
use prost::Message;
use serde_json::{Value, json};

use crate::{
    provider::{ManagedCredential, RequestContext},
    providers::cursor::{auth, connect},
};

static NEXT_ACCOUNT: AtomicU64 = AtomicU64::new(0);
pub const INFERENCE_PATH: &str = "/aiserver.v1.InferenceService/Stream";
pub const MAX_FRAME: usize = 8 * 1024 * 1024;
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(300);

pub struct Client {
    client: reqwest::Client,
    base: String,
    pub credential: ManagedCredential,
}

impl Client {
    pub(super) async fn check_inference_credential(&self) -> anyhow::Result<()> {
        super::inference_auth::tokens(&self.client, &self.base, &self.credential, true).await?;
        Ok(())
    }

    pub fn new(base: &str, credential: ManagedCredential) -> anyhow::Result<Self> {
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

    async fn builder(&self, path: &str, req_id: &str) -> anyhow::Result<reqwest::RequestBuilder> {
        let tokens =
            super::inference_auth::tokens(&self.client, &self.base, &self.credential, false)
                .await?;
        // Stable across token refreshes and isolated between managed accounts.
        let machine = auth::cursor_account_digest(&self.credential.access_token);
        let mut builder = self
            .client
            .post(format!("{}{path}", self.base))
            .bearer_auth(if path == INFERENCE_PATH {
                tokens.inference_token()
            } else {
                &tokens.access_token
            })
            .header("connect-protocol-version", "1")
            .header("x-cursor-client-type", "sand")
            .header("x-cursor-client-version", super::CLIENT_VERSION)
            .header("x-cursor-client-os", std::env::consts::OS)
            .header("x-sand-box-namespace", "prod")
            .header("x-cursor-checksum", super::inference_auth::current_checksum(&machine))
            .header("x-ghost-mode", "true")
            .header("x-request-id", req_id)
            .header("user-agent", "connect-es/1.6.1");
        if let Some(team) = self
            .credential
            .selected_team_id
            .filter(|team| *team > 0 && *team <= 9_007_199_254_740_991)
        {
            builder = builder.header("x-cursor-team-id", team.to_string());
        }
        Ok(builder)
    }

    pub async fn inference(
        &self,
        payload: &super::proto::StreamRequest,
        ctx: &RequestContext,
    ) -> anyhow::Result<reqwest::Response> {
        let request = self
            .builder(INFERENCE_PATH, &ctx.req_id)
            .await?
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
        let headers_timeout = ctx
            .managed_context
            .as_ref()
            .filter(|managed| managed.request_metadata.moderation_fallback.is_some())
            .map_or(Some(Duration::from_secs(120)), |managed| {
                managed.request_metadata.upstream_headers_timeout
            });
        let send = self.client.execute(request);
        let response = if let Some(timeout) = headers_timeout {
            tokio::time::timeout(timeout, send)
                .await
                .map_err(|_| UpstreamStatus {
                    status: 504,
                    message: "Grok Bot response headers timed out".into(),
                    retry_after: None,
                })??
        } else {
            send.await?
        };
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
            .await?
            .json(&body)
            .build()?;
        let response = tokio::time::timeout(Duration::from_secs(60), self.client.execute(request))
            .await
            .context("Grok Bot tool timed out")??;
        let status = response.status();
        if !status.is_success() {
            return Err(UpstreamStatus {
                status: status.as_u16(),
                message: format!("{method} failed"),
                retry_after: response.headers().get(http::header::RETRY_AFTER).cloned(),
            }
            .into());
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
        .managed_context
        .as_ref()
        .context("Grok Bot requires a managed OAuth account")?;
    let mut candidates = managed.candidates(ManagedAccountProvider::GrokBot);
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
    let max_swaps = if managed.request_metadata.moderation_fallback.is_some() {
        managed.account_failover_limit(ManagedAccountProvider::GrokBot)
    } else {
        2
    };
    for credential in candidates.into_iter().take(max_swaps as usize + 1) {
        let selection = if selected {
            managed.select_failover(credential, max_swaps)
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
        if let Some(monitor) = &ctx.monitor {
            if selected {
                let status = last_error
                    .downcast_ref::<UpstreamStatus>()
                    .map_or(502, |error| error.status);
                monitor.account_attempt_retry(
                    &ctx.req_id,
                    "grok_bot",
                    status,
                    &last_error.to_string(),
                );
            }
            monitor.account_selected(&ctx.req_id, &selection.credential.account_name);
            if let Some(model) = &payload.requested_model {
                monitor.model_resolved(&ctx.req_id, &model.model_id);
            }
        }
        selected = true;
        let mut credential = selection.credential;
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
        }
        let client = Client::new(base, credential)?;
        let mut refreshed = false;
        loop {
            let response = match client.inference(payload, ctx).await {
                Ok(response) => response,
                Err(error) if error.downcast_ref::<UpstreamStatus>().is_some() => {
                    // A rejected/missing box credential is a pre-inference
                    // failure. It must not block other accounts in this pool.
                    last_error = error;
                    break;
                },
                Err(error) => return Err(error),
            };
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
                super::inference_auth::tokens(
                    &client.client,
                    &client.base,
                    &client.credential,
                    true,
                )
                .await?;
                refreshed = true;
                if let Some(monitor) = &ctx.monitor {
                    monitor.same_account_retry(&ctx.req_id, "grok_bot_inference_401_refresh");
                }
                continue;
            }
            let retry_after = response.headers().get(http::header::RETRY_AFTER).cloned();
            let message =
                String::from_utf8_lossy(&limited_bytes(response, 64 * 1024).await?).into_owned();
            last_error = anyhow::Error::new(UpstreamStatus {
                status: status.as_u16(),
                message,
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
fn pool_error(error: crate::provider::ManagedAccountPoolError) -> anyhow::Error {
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
    usage: &crate::providers::cursor::usage::UsageProvenance,
    searches: u64,
    fetches: u64,
) -> Value {
    json!({"source":"grok_bot_inference", "tokens":usage, "server_tool_use":{"web_search_requests":searches,"web_fetch_requests":fetches}})
}
