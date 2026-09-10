//! Grok consumer billing gRPC-Web reset-token inventory and redemption.
//!
//! Wire contract: ConsumerUiSvc.GetRemainingResets / RedeemReset. The web
//! descriptor uses field 10 for token_id and response tokens, and fields 20/30
//! for grant/expiry timestamps. Redemption always names one specific token.

use std::{fmt, time::Duration};

use futures_util::StreamExt;
use llm_access_core::store::{AdminCursorAccountCredential, GrokResetCredit, GrokResetCredits};
use prost::Message;

mod availability;
mod clearance;

pub use availability::{GrokResetStatus, grok_reset_status};

const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

/// Authenticated consumer billing RPC client using the account proxy.
#[derive(Clone)]
pub struct GrokResetClient {
    client: reqwest::Client,
    base: String,
    clearance: Option<clearance::ClearanceProvider>,
}

/// Automatically acquired browser clearance for the Grok billing origin.
/// Authentication remains the managed account's OAuth token.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrokResetBrowserCredentials {
    /// Opaque Cloudflare clearance cookie; never included in account views.
    pub cf_clearance: String,
    /// Exact browser user agent associated with that clearance.
    pub user_agent: String,
}

impl fmt::Debug for GrokResetBrowserCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GrokResetBrowserCredentials { [redacted] }")
    }
}

impl GrokResetBrowserCredentials {
    /// Validate cookie/header syntax without including secrets in errors.
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.cf_clearance.is_empty()
                && self.cf_clearance.len() <= 4096
                && self
                    .cf_clearance
                    .bytes()
                    .all(|b| b.is_ascii_graphic() && b != b';' && b != b','),
            "Invalid Grok cf_clearance cookie"
        );
        anyhow::ensure!(
            !self.user_agent.trim().is_empty()
                && self.user_agent.len() <= 1024
                && self
                    .user_agent
                    .bytes()
                    .all(|b| b.is_ascii_graphic() || b == b' '),
            "Invalid Grok browser user agent"
        );
        Ok(())
    }
}

/// Transport failures after submission are ambiguous; callers must retain the
/// durable reset barrier instead of trying a different token.
#[derive(Debug, Clone)]
pub struct GrokResetError {
    /// HTTP status when a response was received.
    pub http_status: Option<u16>,
    /// gRPC status when valid trailers were received.
    pub grpc_status: Option<u32>,
    /// Sanitized message without upstream bodies or credentials.
    pub message: String,
    /// The failure happened before submitting any billing request.
    pub before_submission: bool,
    /// Cloudflare explicitly returned its challenge response.
    pub cloudflare_challenge: bool,
}

impl GrokResetError {
    /// Whether the upstream explicitly rejected the credential.
    pub fn is_authentication(&self) -> bool {
        self.http_status == Some(401) || self.grpc_status == Some(16)
    }

    /// Whether the response proves the mutation was not accepted.
    pub fn definitely_rejected(&self) -> bool {
        self.before_submission
            || matches!(self.http_status, Some(400 | 401 | 403 | 404 | 429))
            || matches!(self.grpc_status, Some(3 | 7 | 12 | 16))
    }

    fn protocol(message: &str) -> Self {
        Self {
            http_status: None,
            grpc_status: None,
            message: message.into(),
            before_submission: false,
            cloudflare_challenge: false,
        }
    }
}

impl fmt::Display for GrokResetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for GrokResetError {}

#[derive(Clone, PartialEq, Message)]
struct RemainingResets {
    #[prost(message, repeated, tag = "10")]
    tokens: Vec<ResetToken>,
}
#[derive(Clone, PartialEq, Message)]
struct ResetToken {
    #[prost(string, tag = "10")]
    token_id: String,
    #[prost(message, optional, tag = "20")]
    granted_at: Option<prost_types::Timestamp>,
    #[prost(message, optional, tag = "30")]
    expires_at: Option<prost_types::Timestamp>,
}
#[derive(Clone, PartialEq, Message)]
struct RedeemReset {
    #[prost(string, tag = "10")]
    token_id: String,
}

impl GrokResetClient {
    /// Construct a bounded client. Browser verification uses the same resolved
    /// account proxy as billing RPCs, or direct egress when none is configured.
    pub fn new(credential: &AdminCursorAccountCredential) -> anyhow::Result<Self> {
        let client = llm_access_support::provider_http::apply_provider_proxy(
            reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(10))
                .timeout(Duration::from_secs(30)),
            credential.proxy.as_ref(),
        )?
        .build()?;
        let base = crate::config::grok_billing_base_url();
        let clearance = availability::SERVICE
            .endpoint
            .clone()
            .map(|endpoint| {
                let origin = format!("{}/", base.trim_end_matches('/'));
                clearance::ClearanceProvider::new(endpoint, origin, credential.proxy.clone())
            })
            .transpose()?;
        Ok(Self {
            client,
            base,
            clearance,
        })
    }

    /// Fetch remaining reset tokens without consuming any.
    pub async fn inventory(&self, token: &str) -> Result<GrokResetCredits, GrokResetError> {
        let browser = self.browser_credentials().await?;
        let first = self
            .rpc(token, "GetRemainingResets", &[], browser.as_ref())
            .await;
        let payload = match first {
            Err(error) if error.cloudflare_challenge && self.clearance.is_some() => {
                self.invalidate(browser.as_ref()).await;
                let refreshed = self.browser_credentials().await?;
                self.rpc(token, "GetRemainingResets", &[], refreshed.as_ref())
                    .await?
            },
            result => result?,
        };
        let decoded = RemainingResets::decode(payload.as_slice())
            .map_err(|_| GrokResetError::protocol("Invalid Grok reset-token inventory"))?;
        let mut ids = std::collections::HashSet::new();
        let mut credits = Vec::with_capacity(decoded.tokens.len());
        for token in decoded.tokens {
            if token.token_id.trim().is_empty()
                || token.token_id.len() > 256
                || token.token_id.chars().any(char::is_control)
                || !ids.insert(token.token_id.clone())
            {
                return Err(GrokResetError::protocol("Invalid or duplicate Grok reset-token ID"));
            }
            credits.push(GrokResetCredit {
                id: token.token_id,
                granted_at_ms: timestamp_ms(token.granted_at),
                expires_at_ms: timestamp_ms(token.expires_at),
            });
        }
        Ok(GrokResetCredits {
            credits,
        })
    }

    /// No transport retry: an interrupted call may already have spent this
    /// card.
    pub async fn redeem(&self, token: &str, credit_id: &str) -> Result<(), GrokResetError> {
        if credit_id.trim().is_empty()
            || credit_id.len() > 256
            || credit_id.chars().any(char::is_control)
        {
            return Err(GrokResetError::protocol("Invalid Grok reset-token ID"));
        }
        let browser = self.browser_credentials().await?;
        let result = self
            .rpc(
                token,
                "RedeemReset",
                &RedeemReset {
                    token_id: credit_id.into(),
                }
                .encode_to_vec(),
                browser.as_ref(),
            )
            .await;
        if result
            .as_ref()
            .is_err_and(|error| error.cloudflare_challenge)
        {
            self.invalidate(browser.as_ref()).await;
        }
        // Even explicit rejection is not retried here; the next operation must
        // obtain a fresh inventory and pass the durable claim rules again.
        result.map(|_| ())
    }

    async fn browser_credentials(
        &self,
    ) -> Result<Option<GrokResetBrowserCredentials>, GrokResetError> {
        match &self.clearance {
            Some(provider) => provider.get().await.map(Some),
            None => Err(grok_reset_status().await.error()),
        }
    }

    async fn invalidate(&self, browser: Option<&GrokResetBrowserCredentials>) {
        if let (Some(provider), Some(browser)) = (&self.clearance, browser) {
            provider.invalidate(browser).await;
        }
    }

    async fn rpc(
        &self,
        token: &str,
        method: &str,
        payload: &[u8],
        browser: Option<&GrokResetBrowserCredentials>,
    ) -> Result<Vec<u8>, GrokResetError> {
        let mut frame = Vec::with_capacity(5 + payload.len());
        frame.push(0);
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(payload);
        let mut request = self
            .client
            .post(format!(
                "{}/prod_mc_billing.ConsumerUiSvc/{method}",
                self.base.trim_end_matches('/')
            ))
            .bearer_auth(token)
            .header("X-XAI-Token-Auth", "xai-grok-cli")
            .header("Content-Type", "application/grpc-web+proto")
            .header("x-grpc-web", "1")
            .header("Origin", "https://grok.com")
            .body(frame);
        if let Some(browser) = browser {
            request = request
                .header("Cookie", format!("cf_clearance={}", browser.cf_clearance))
                .header("User-Agent", &browser.user_agent);
        }
        let response = request.send().await.map_err(|_| {
            GrokResetError::protocol("Grok reset request transport failed; outcome is unknown")
        })?;
        let status = response.status();
        if !status.is_success() {
            return Err(GrokResetError {
                http_status: Some(status.as_u16()),
                grpc_status: None,
                message: format!("Grok reset service returned HTTP {}", status.as_u16()),
                before_submission: false,
                cloudflare_challenge: status.as_u16() == 403
                    && response
                        .headers()
                        .get("cf-mitigated")
                        .is_some_and(|value| value == "challenge"),
            });
        }
        let header_status = response
            .headers()
            .get("grpc-status")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let mut stream = response.bytes_stream();
        let mut body = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| {
                GrokResetError::protocol("Grok reset response interrupted; outcome is unknown")
            })?;
            if body.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
                return Err(GrokResetError::protocol(
                    "Grok reset response exceeded the size limit",
                ));
            }
            body.extend_from_slice(&chunk);
        }
        decode_grpc_web(&body, header_status.as_deref())
    }
}

fn timestamp_ms(value: Option<prost_types::Timestamp>) -> Option<i64> {
    let value = value?;
    if !(0..1_000_000_000).contains(&value.nanos) {
        return None;
    }
    value
        .seconds
        .checked_mul(1000)?
        .checked_add(i64::from(value.nanos / 1_000_000))
}

fn decode_grpc_web(body: &[u8], header_status: Option<&str>) -> Result<Vec<u8>, GrokResetError> {
    let mut input = body;
    let mut payload = None;
    let mut trailers_seen = false;
    let mut status = header_status.map(str::to_owned);
    while !input.is_empty() {
        if input.len() < 5 || trailers_seen {
            return Err(GrokResetError::protocol("Malformed Grok gRPC-Web framing"));
        }
        let flag = input[0];
        let length = u32::from_be_bytes(input[1..5].try_into().expect("four bytes")) as usize;
        input = &input[5..];
        if length > input.len() {
            return Err(GrokResetError::protocol("Truncated Grok gRPC-Web frame"));
        }
        let chunk = &input[..length];
        input = &input[length..];
        match flag {
            0 if payload.is_none() => payload = Some(chunk.to_vec()),
            0x80 => {
                trailers_seen = true;
                let text = std::str::from_utf8(chunk)
                    .map_err(|_| GrokResetError::protocol("Invalid Grok gRPC-Web trailers"))?;
                let mut trailer_status = None;
                for line in text.split("\r\n").filter(|line| !line.is_empty()) {
                    let Some((key, value)) = line.split_once(':') else {
                        return Err(GrokResetError::protocol("Invalid Grok gRPC-Web trailer"));
                    };
                    if key.trim().eq_ignore_ascii_case("grpc-status") {
                        if trailer_status.is_some() {
                            return Err(GrokResetError::protocol("Duplicate Grok gRPC status"));
                        }
                        trailer_status = Some(value.trim().to_owned());
                    }
                }
                if let Some(trailer) = trailer_status {
                    if status.as_ref().is_some_and(|header| header != &trailer) {
                        return Err(GrokResetError::protocol("Conflicting Grok gRPC status"));
                    }
                    status = Some(trailer);
                }
            },
            _ => return Err(GrokResetError::protocol("Unsupported Grok gRPC-Web frame")),
        }
    }
    let status = status
        .and_then(|v| v.parse::<u32>().ok())
        .ok_or_else(|| GrokResetError::protocol("Missing or invalid Grok gRPC status"))?;
    if status != 0 {
        return Err(GrokResetError {
            http_status: Some(200),
            grpc_status: Some(status),
            message: format!("Grok reset service returned gRPC status {status}"),
            before_submission: false,
            cloudflare_challenge: false,
        });
    }
    payload.ok_or_else(|| GrokResetError::protocol("Missing Grok gRPC response message"))
}

#[cfg(test)]
mod tests;
