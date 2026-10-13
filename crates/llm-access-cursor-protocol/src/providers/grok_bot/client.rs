//! OAuth transport for GrokBotService, with shared quota and affinity
//! admission.
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use anyhow::{Context, bail, ensure};
use base64::Engine;
use bytes::Bytes;
use futures_util::StreamExt;
use llm_access_core::{store::ManagedAccountProvider, usage::UsageUpstreamRequest};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{
    provider::{ManagedCredential, RequestContext},
    providers::cursor::connect,
};
static NEXT_ACCOUNT: AtomicU64 = AtomicU64::new(0);
#[path = "attachment.rs"]
mod attachment;
pub const MAX_FRAME: usize = 8 * 1024 * 1024;
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const SERVICE: &str = "/aiserver.v1.GrokBotService/";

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
    fn builder(&self, method: &str, ctx: &RequestContext) -> reqwest::RequestBuilder {
        let mut request = self
            .client
            .post(format!("{}{SERVICE}{method}", self.base))
            .bearer_auth(&self.credential.access_token)
            .header("connect-protocol-version", "1")
            .header("x-cursor-client-type", "sand")
            .header("x-cursor-client-version", super::CLIENT_VERSION)
            .header("x-cursor-client-os", std::env::consts::OS)
            .header("x-sand-box-namespace", "prod")
            .header("x-cursor-checksum", super::request_checksum(&self.credential.access_token))
            .header("x-ghost-mode", "true")
            .header("x-request-id", &ctx.req_id)
            .header("user-agent", "connect-es/1.6.1");
        if let Some(team) = self
            .credential
            .selected_team_id
            .filter(|n| *n > 0 && *n <= 9_007_199_254_740_991)
        {
            request = request.header("x-cursor-team-id", team.to_string());
        }
        request
    }
    async fn execute(
        &self,
        request: reqwest::Request,
        ctx: &RequestContext,
        track: bool,
    ) -> anyhow::Result<reqwest::Response> {
        if track && let Some(monitor) = &ctx.monitor {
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
        let response = tokio::time::timeout(Duration::from_secs(45), self.client.execute(request))
            .await
            .context("Grok Bot response headers timed out")??;
        if track && let Some(monitor) = &ctx.monitor {
            monitor.upstream_headers_received(&ctx.req_id);
        }
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let retry_after = response.headers().get(http::header::RETRY_AFTER).cloned();
            let bytes = limited_bytes(response, 64 * 1024).await?;
            let message = serde_json::from_slice::<Value>(&bytes)
                .ok()
                .and_then(|v| {
                    connect::parse_connect_error(json!({"error": &v}).to_string().as_bytes())
                        .map(|error| error.message)
                        .or_else(|| v.get("message").and_then(Value::as_str).map(str::to_owned))
                })
                .unwrap_or_else(|| "Grok Bot RPC failed".into());
            return Err(UpstreamStatus {
                status,
                message,
                retry_after,
            }
            .into());
        }
        Ok(response)
    }
    pub async fn unary(
        &self,
        method: &str,
        body: Value,
        ctx: &RequestContext,
    ) -> anyhow::Result<Value> {
        let request = self
            .builder(method, ctx)
            .timeout(Duration::from_secs(45))
            .json(&body)
            .build()?;
        let response = self
            .execute(
                request,
                ctx,
                matches!(method, "CreateGrokBotTemporalAgent" | "SendGrokBotUserMessage"),
            )
            .await?;
        serde_json::from_slice(&limited_bytes(response, MAX_FRAME).await?)
            .context("Invalid Grok Bot RPC response")
    }

    async fn upload_box_request(
        &self,
        agent: &str,
        prompt: &str,
        ctx: &RequestContext,
    ) -> anyhow::Result<String> {
        // The gateway's 1 MiB prepared-prompt cap fits one desktop upload chunk
        // (4 MiB). Send the complete UTF-8 prompt without summarizing or splitting
        // turns.
        ensure!(prompt.len() <= super::request::MAX_TEXT, "Grok Bot attachment exceeds 1 MiB");
        let sha256 = format!("{:x}", Sha256::digest(prompt.as_bytes()));
        let uploaded = self
            .unary(
                "UploadGrokBotAgentAttachmentChunk",
                json!({
                    "agentId":agent, "sessionId":"", "uploadId":uuid::Uuid::new_v4().to_string(),
                    "fileName":super::request::ATTACHMENT_NAME, "offset":"0",
                    "totalSize":prompt.len().to_string(),
                    "data":base64::engine::general_purpose::STANDARD.encode(prompt),
                    "sha256Hex":sha256,
                }),
                ctx,
            )
            .await?;
        ensure!(
            uploaded["receivedBytes"]
                .as_str()
                .and_then(|s| s.parse::<usize>().ok())
                == Some(prompt.len()),
            "Grok Bot attachment upload did not acknowledge the complete request"
        );
        let path = uploaded["path"]
            .as_str()
            .context("Grok Bot attachment upload did not commit the request")?;
        let prefix = format!("/home/box/sand-data/agents/{agent}/attachments/");
        let name = path
            .strip_prefix(&prefix)
            .context("Grok Bot returned an unrelated attachment path")?;
        ensure!(
            !name.is_empty()
                && name != "."
                && name != ".."
                && !name.contains(['/', '\\'])
                && !name.chars().any(char::is_control),
            "Grok Bot returned an invalid attachment path"
        );
        Ok(path.to_owned())
    }
    pub async fn watch(
        &self,
        agent: &str,
        ctx: &RequestContext,
    ) -> anyhow::Result<reqwest::Response> {
        // Match the desktop watcher, including automatically created agents.
        // Every transcript/status frame is still filtered to our exact UUID.
        let payload = json!({"cursors":[{"agentId":agent,"generation":0,"afterUpdatedSeq":"0","sessionId":""}],"includeUnlistedAgents":true,"inlineBodyMaxBytes":MAX_FRAME});
        let request = self
            .builder("WatchGrokBotTranscripts", ctx)
            .header("content-type", "application/connect+json")
            .body(connect::encode_connect_frame(serde_json::to_vec(&payload)?, 0))
            .build()?;
        let response = self.execute(request, ctx, false).await?;
        ensure!(
            response
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.starts_with("application/connect+json")),
            "Grok Bot returned an unexpected watch content type"
        );
        Ok(response)
    }

    /// Follow the desktop transcript reader: re-list omitted rows, then resolve
    /// content-addressed bodies through the authenticated store presign RPC.
    pub async fn transcript_body(
        &self,
        agent: &str,
        generation: u64,
        entry: &Value,
        ctx: &RequestContext,
    ) -> anyhow::Result<Vec<u8>> {
        let mut entry = entry.clone();
        if entry["body"].is_null() && entry["blobHash"].is_null() && entry["bodyOmitted"] == true {
            let seq = entry["seq"]
                .as_str()
                .context("Missing Grok Bot transcript sequence")?
                .parse::<u64>()?;
            let before = seq
                .checked_add(1)
                .context("Grok Bot transcript sequence overflow")?;
            let page = self
                .unary(
                    "ListGrokBotTranscriptEntries",
                    json!({
                        "agentId":agent, "sessionId":"", "generation":generation,
                        "beforeSeq":before.to_string(), "limit":1,
                    }),
                    ctx,
                )
                .await?;
            ensure!(
                page["generation"].as_u64().unwrap_or(0) == generation,
                "Grok Bot transcript generation changed while retrieving a body"
            );
            let row = page["entries"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|row| row["seq"] == entry["seq"])
                .context("Grok Bot omitted transcript body is unavailable")?;
            ensure!(
                row["entryKind"] == entry["entryKind"],
                "Grok Bot transcript entry changed while retrieving a body"
            );
            entry = row.clone();
        }
        if let Some(body) = entry["body"].as_str() {
            ensure!(body.len() <= MAX_FRAME, "Grok Bot transcript body exceeds size limit");
            return Ok(base64::engine::general_purpose::STANDARD.decode(body)?);
        }
        let hash = entry["blobHash"]
            .as_str()
            .context("Missing Grok Bot transcript body")?;
        ensure!(
            hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()),
            "Invalid Grok Bot transcript blob hash"
        );
        let path = format!("blobs/{hash}");
        let signed = self
            .unary("PresignSandBoxStoreReads", json!({"relPaths":[path]}), ctx)
            .await?;
        let instruction = signed["instructions"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|row| row["relPath"] == path)
            .context("Grok Bot did not provide the requested transcript blob")?;
        let url = blob_url(
            instruction["url"]
                .as_str()
                .context("Missing Grok Bot blob URL")?,
        )?;
        // The presigned URL carries its own authorization. Never send the
        // account token or Cursor headers to the blob host, nor follow redirects.
        let response = self
            .client
            .get(url)
            .timeout(Duration::from_secs(30))
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("Grok Bot transcript blob request failed"))?;
        ensure!(
            response.status().is_success(),
            "Grok Bot transcript blob returned HTTP {}",
            response.status()
        );
        let bytes = limited_bytes(response, MAX_FRAME).await.map_err(|_| {
            anyhow::anyhow!("Grok Bot transcript blob body could not be read within limits")
        })?;
        verified_blob(hash, bytes)
    }
}

fn blob_url(value: &str) -> anyhow::Result<url::Url> {
    let url = url::Url::parse(value).context("Invalid Grok Bot transcript blob URL")?;
    ensure!(
        url.scheme() == "https"
            && url.host_str().is_some()
            && url.username().is_empty()
            && url.password().is_none(),
        "Invalid Grok Bot transcript blob URL"
    );
    Ok(url)
}

fn verified_blob(hash: &str, bytes: Bytes) -> anyhow::Result<Vec<u8>> {
    ensure!(
        format!("{:x}", Sha256::digest(&bytes)).eq_ignore_ascii_case(hash),
        "Grok Bot transcript blob checksum mismatch"
    );
    Ok(bytes.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blob_reads_require_https_and_matching_content() {
        for url in
            ["http://example.com/blob", "file:///tmp/blob", "https://user:secret@example.com/blob"]
        {
            assert!(blob_url(url).is_err());
        }
        assert!(blob_url("https://example.com/blob?signature=value").is_ok());
        let bytes = Bytes::from_static(b"complete body");
        let hash = format!("{:x}", Sha256::digest(&bytes));
        assert_eq!(verified_blob(&hash, bytes.clone()).unwrap(), bytes);
        assert!(verified_blob(&hash, Bytes::from_static(b"truncated")).is_err());
    }
}

/// No message is sent until admission completes. Once an agent is created we
/// never replay that request against another account on an ambiguous failure.
pub async fn open(base: &str, ctx: &RequestContext) -> anyhow::Result<Client> {
    let managed = ctx
        .managed_context
        .as_ref()
        .context("Grok Bot requires a managed OAuth account")?;
    let candidates = managed.quota_ordered_candidates(
        &[ManagedAccountProvider::GrokBot],
        ctx.session_id.as_deref(),
        NEXT_ACCOUNT.fetch_add(1, Ordering::Relaxed),
    );
    let max_swaps = candidates.len().saturating_sub(1).min(u32::MAX as usize) as u32;
    let mut selected = false;
    let mut last_error = anyhow::Error::new(UpstreamStatus {
        status: 503,
        message: "No eligible Grok Bot OAuth account for this key".into(),
        retry_after: None,
    });
    for credential in candidates {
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
        selected = true;
        let mut credential = selection.credential;
        if let Some(monitor) = &ctx.monitor {
            monitor.account_selected(&ctx.req_id, &credential.account_name);
        }
        if crate::managed_auth::credential_needs_refresh(&credential) {
            match managed.refresh_current(&credential.access_token).await {
                Ok(Some(rotated)) => credential = rotated,
                Ok(None) => {
                    last_error = UpstreamStatus {
                        status: 401,
                        message: "Grok Bot OAuth has expired and cannot be refreshed".into(),
                        retry_after: None,
                    }
                    .into();
                    continue;
                },
                Err(e) => {
                    last_error = pool_error(e);
                    continue;
                },
            }
        }
        return Client::new(base, credential);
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
