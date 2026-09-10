//! On-demand browser verification, shared by billing clients on the same
//! egress. The solver receives only the public origin and proxy, never account
//! tokens.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::StreamExt;
use llm_access_core::store::ProviderProxyConfig;
use once_cell::sync::Lazy;
use serde::Deserialize;
use tokio::sync::Mutex;

use super::{GrokResetBrowserCredentials, GrokResetError, MAX_RESPONSE_BYTES};

const REFRESH_AFTER: Duration = Duration::from_secs(15 * 60);
static CACHE: Lazy<Arc<Mutex<HashMap<CacheKey, Entry>>>> = Lazy::new(Default::default);

type CacheKey = (String, String, Option<ProviderProxyConfig>);
struct Entry {
    browser: GrokResetBrowserCredentials,
    valid_until: Instant,
}

#[derive(Clone)]
pub(super) struct ClearanceProvider {
    key: CacheKey,
    client: reqwest::Client,
    cache: Arc<Mutex<HashMap<CacheKey, Entry>>>,
    availability: Arc<super::availability::ResetAvailability>,
}

impl ClearanceProvider {
    pub(super) fn new(
        endpoint: String,
        origin: String,
        proxy: Option<ProviderProxyConfig>,
    ) -> anyhow::Result<Self> {
        // Billing RPCs and verification must leave from the same configured egress.
        // Disable inherited process proxies for the internal verification service.
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(75))
            .build()?;
        // Validate proxy support before any reset claim or browser work.
        solver_proxy(proxy.as_ref())?;
        Ok(Self {
            key: (endpoint, origin, proxy),
            client,
            cache: CACHE.clone(),
            availability: super::availability::SERVICE.clone(),
        })
    }

    pub(super) async fn get(&self) -> Result<GrokResetBrowserCredentials, GrokResetError> {
        // Holding this lock across acquisition provides single-flight behavior and
        // ensures at most one memory-intensive browser runs for this process.
        let mut cache = self.cache.lock().await;
        // Check after acquiring the shared lock so queued accounts also stop
        // after a failed acquisition. Cached cookies must not bypass the latch.
        self.availability.require_available().await?;
        let now = Instant::now();
        if let Some(entry) = cache.get(&self.key).filter(|entry| entry.valid_until > now) {
            return Ok(entry.browser.clone());
        }
        cache.retain(|_, entry| entry.valid_until > now);
        if cache.len() >= 64 {
            return Err(failure("Grok browser verification cache capacity reached"));
        }
        let (browser, lifetime) = match self.acquire().await {
            Ok(result) => result,
            Err(error) => {
                self.availability.fail().await;
                return Err(error);
            },
        };
        cache.insert(self.key.clone(), Entry {
            browser: browser.clone(),
            valid_until: Instant::now() + lifetime,
        });
        Ok(browser)
    }

    pub(super) async fn invalidate(&self, rejected: &GrokResetBrowserCredentials) {
        let mut cache = self.cache.lock().await;
        if cache
            .get(&self.key)
            .map(|entry| &entry.browser)
            .is_some_and(|browser| browser.cf_clearance == rejected.cf_clearance)
        {
            cache.remove(&self.key);
        }
    }

    async fn acquire(&self) -> Result<(GrokResetBrowserCredentials, Duration), GrokResetError> {
        let mut body = serde_json::json!({"cmd":"request.get", "url":self.key.1, "maxTimeout":60000, "returnOnlyCookies":true});
        if let Some(proxy) = solver_proxy(self.key.2.as_ref())
            .map_err(|_| failure("Unsupported Grok verification proxy"))?
        {
            body["proxy"] = proxy;
        }
        let response = self
            .client
            .post(&self.key.0)
            .json(&body)
            .send()
            .await
            .map_err(|_| failure("Grok browser verification service is unavailable"))?;
        if !response.status().is_success() {
            return Err(failure("Grok browser verification service rejected the request"));
        }
        let mut bytes = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk =
                chunk.map_err(|_| failure("Grok browser verification response was interrupted"))?;
            if bytes.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
                return Err(failure("Grok browser verification response exceeded the size limit"));
            }
            bytes.extend_from_slice(&chunk);
        }
        let response: SolverResponse = serde_json::from_slice(&bytes)
            .map_err(|_| failure("Invalid Grok browser verification response"))?;
        parse_response(response, &self.key.1, std::time::SystemTime::now())
    }
}

pub(super) fn failure(message: &str) -> GrokResetError {
    // No billing request has been sent. This is a definite local preparation
    // failure, not an ambiguous redemption; the durable claim may be released.
    GrokResetError {
        http_status: None,
        grpc_status: None,
        message: message.into(),
        before_submission: true,
        cloudflare_challenge: false,
    }
}

fn solver_proxy(proxy: Option<&ProviderProxyConfig>) -> anyhow::Result<Option<serde_json::Value>> {
    let Some(proxy) = proxy else {
        return Ok(None);
    };
    let mut url = url::Url::parse(&proxy.proxy_url)
        .map_err(|_| anyhow::anyhow!("Invalid Grok verification proxy URL"))?;
    anyhow::ensure!(
        matches!(url.scheme(), "http" | "https" | "socks5" | "socks5h"),
        "Unsupported Grok verification proxy scheme"
    );
    let username = proxy
        .proxy_username
        .clone()
        .or_else(|| (!url.username().is_empty()).then(|| decode_url_userinfo(url.username())));
    let password = proxy
        .proxy_password
        .clone()
        .or_else(|| url.password().map(decode_url_userinfo))
        .unwrap_or_default();
    if url.scheme() == "socks5h" {
        let _ = url.set_scheme("socks5");
    }
    anyhow::ensure!(
        !(url.scheme() == "socks5" && username.is_some()),
        "Grok browser verification requires an unauthenticated SOCKS proxy or an HTTP proxy"
    );
    url.set_username("")
        .map_err(|_| anyhow::anyhow!("Invalid Grok verification proxy"))?;
    url.set_password(None)
        .map_err(|_| anyhow::anyhow!("Invalid Grok verification proxy"))?;
    let mut value = serde_json::json!({"url":url.as_str()});
    if let Some(username) = username {
        value["username"] = username.into();
        value["password"] = password.into();
    }
    Ok(Some(value))
}

fn decode_url_userinfo(value: &str) -> String {
    // URL userinfo uses percent encoding; unlike form data a literal '+' is '+'.
    url::form_urlencoded::parse(format!("v={}", value.replace('+', "%2B")).as_bytes())
        .next()
        .map(|(_, v)| v.into_owned())
        .unwrap_or_default()
}

#[derive(Deserialize)]
struct SolverResponse {
    status: String,
    solution: Option<Solution>,
}
#[derive(Deserialize)]
struct Solution {
    status: u16,
    #[serde(rename = "userAgent")]
    user_agent: String,
    cookies: Vec<Cookie>,
}
#[derive(Deserialize)]
struct Cookie {
    name: String,
    value: String,
    domain: String,
    expiry: Option<f64>,
}

fn parse_response(
    response: SolverResponse,
    origin: &str,
    now: std::time::SystemTime,
) -> Result<(GrokResetBrowserCredentials, Duration), GrokResetError> {
    if response.status != "ok" {
        return Err(failure("Grok browser verification did not complete"));
    }
    let solution = response
        .solution
        .filter(|s| (200..300).contains(&s.status))
        .ok_or_else(|| failure("Grok browser verification did not reach the origin"))?;
    let origin = url::Url::parse(origin).map_err(|_| failure("Invalid Grok billing origin"))?;
    let host = origin
        .host_str()
        .ok_or_else(|| failure("Invalid Grok billing origin"))?;
    let cookie = solution
        .cookies
        .into_iter()
        .find(|c| c.name == "cf_clearance" && c.domain.trim_start_matches('.') == host)
        .ok_or_else(|| failure("Grok browser verification returned no clearance cookie"))?;
    let now = now
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64();
    let remaining = cookie
        .expiry
        .filter(|expiry| expiry.is_finite() && *expiry > now + 60.0)
        .ok_or_else(|| {
            failure("Grok browser verification returned an expired or undated clearance")
        })?
        - now
        - 60.0;
    // Cookie Expires can exceed the server-side challenge passage window. Renew
    // proactively every 15 minutes and immediately after an explicit challenge.
    let lifetime = Duration::from_secs_f64(remaining.min(REFRESH_AFTER.as_secs_f64()));
    let browser = GrokResetBrowserCredentials {
        cf_clearance: cookie.value,
        user_agent: solution.user_agent,
    };
    browser
        .validate()
        .map_err(|_| failure("Invalid Grok browser verification credentials"))?;
    Ok((browser, lifetime))
}

#[cfg(test)]
pub(super) mod tests;
