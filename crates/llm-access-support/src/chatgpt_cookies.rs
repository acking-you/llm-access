//! Process-memory storage for allowlisted ChatGPT infrastructure cookies.

use std::{
    collections::VecDeque,
    sync::{Arc, LazyLock, Mutex},
};

use llm_access_core::store::ProviderProxyConfig;
use reqwest::{
    cookie::{CookieStore, Jar},
    header::HeaderValue,
    Url,
};

/// Allowlisted infrastructure cookies shared by HTTP and WebSocket transports.
#[derive(Debug, Default)]
pub struct ChatGptCookies(Jar);

type CookieScopes = VecDeque<(Option<ProviderProxyConfig>, Arc<ChatGptCookies>)>;
static SCOPES: LazyLock<Mutex<CookieScopes>> = LazyLock::new(|| Mutex::new(VecDeque::new()));

/// Use the same bounded cookie scope for transports sharing a resolved proxy.
/// Credentials participate in scope identity; authentication cookies are never
/// stored.
pub fn shared_chatgpt_cookies(proxy: Option<&ProviderProxyConfig>) -> Arc<ChatGptCookies> {
    let mut scopes = SCOPES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let key = proxy.cloned();
    let jar = scopes
        .iter()
        .position(|(known, _)| *known == key)
        .and_then(|index| scopes.remove(index))
        .map(|(_, jar)| jar)
        .unwrap_or_else(|| Arc::new(ChatGptCookies::default()));
    scopes.push_back((key, Arc::clone(&jar)));
    if scopes.len() > 256 {
        scopes.pop_front();
    }
    jar
}

impl ChatGptCookies {
    /// Replay only cookies valid for the HTTPS equivalent of a secure socket
    /// URL.
    pub fn websocket_cookies(&self, url: &Url) -> Option<HeaderValue> {
        let mut url = url.clone();
        if url.scheme() != "wss" {
            return None;
        }
        url.set_scheme("https").ok()?;
        self.cookies(&url)
    }

    /// Store allowlisted cookies from successful or failed secure handshakes.
    pub fn capture_websocket_headers(&self, url: &Url, headers: &http::HeaderMap) {
        let mut url = url.clone();
        if url.scheme() != "wss" || url.set_scheme("https").is_err() {
            return;
        }
        self.set_cookies(&mut headers.get_all(http::header::SET_COOKIE).iter(), &url);
    }
}

fn allowed_url(url: &Url) -> bool {
    url.scheme() == "https"
        && url.host_str().is_some_and(|host| {
            matches!(host, "chatgpt.com" | "chat.openai.com" | "chatgpt-staging.com")
                || host.ends_with(".chatgpt.com")
                || host.ends_with(".chatgpt-staging.com")
        })
}

fn allowed_name(name: &str) -> bool {
    matches!(
        name,
        "__cf_bm"
            | "__cflb"
            | "__cfruid"
            | "__cfseq"
            | "__cfwaitingroom"
            | "__oailb"
            | "_cfuvid"
            | "cf_clearance"
            | "cf_ob_info"
            | "cf_use_ob"
    ) || name.starts_with("cf_chl_")
}

impl CookieStore for ChatGptCookies {
    fn set_cookies(&self, headers: &mut dyn Iterator<Item = &HeaderValue>, url: &Url) {
        if allowed_url(url) {
            self.0.set_cookies(
                &mut headers.filter(|header| {
                    header
                        .to_str()
                        .ok()
                        .and_then(|value| value.split_once('='))
                        .is_some_and(|(name, _)| allowed_name(name.trim()))
                }),
                url,
            );
        }
    }

    fn cookies(&self, url: &Url) -> Option<HeaderValue> {
        allowed_url(url).then(|| self.0.cookies(url)).flatten()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_and_websocket_exchange_only_scoped_infrastructure_cookies() {
        let jar = ChatGptCookies::default();
        let https = Url::parse("https://chatgpt.com/backend-api/codex/responses").expect("URL");
        let wss = Url::parse("wss://chatgpt.com/backend-api/codex/responses").expect("URL");
        jar.set_cookies(
            &mut [HeaderValue::from_static("__oailb=http; Path=/backend-api; Secure")].iter(),
            &https,
        );
        assert_eq!(jar.websocket_cookies(&wss), Some(HeaderValue::from_static("__oailb=http")));
        let mut headers = http::HeaderMap::new();
        headers.append(
            http::header::SET_COOKIE,
            HeaderValue::from_static("__oailb=socket; Path=/backend-api; Secure"),
        );
        headers.append(
            http::header::SET_COOKIE,
            HeaderValue::from_static("session=secret; Path=/; Secure"),
        );
        jar.capture_websocket_headers(&wss, &headers);
        assert_eq!(jar.cookies(&https), Some(HeaderValue::from_static("__oailb=socket")));
        for url in [
            "ws://chatgpt.com/backend-api/codex/responses",
            "wss://chatgpt.com.evil.test/backend-api/codex/responses",
            "wss://chatgpt.com/",
        ] {
            assert_eq!(jar.websocket_cookies(&Url::parse(url).expect("URL")), None);
        }
        let proxy = ProviderProxyConfig {
            proxy_url: "http://cookie-scope.test".into(),
            proxy_username: None,
            proxy_password: None,
        };
        assert!(Arc::ptr_eq(
            &shared_chatgpt_cookies(Some(&proxy)),
            &shared_chatgpt_cookies(Some(&proxy))
        ));
        assert!(!Arc::ptr_eq(&shared_chatgpt_cookies(Some(&proxy)), &shared_chatgpt_cookies(None)));
    }

    #[test]
    fn routing_cookies_respect_scope_expiry_and_exclude_authentication() {
        let store = ChatGptCookies::default();
        let url = Url::parse("https://chatgpt.com/backend-api/codex/responses").expect("test URL");
        let headers = [
            HeaderValue::from_static("__oailb=route; Path=/backend-api; Secure; Max-Age=3600"),
            HeaderValue::from_static("session=secret; Path=/backend-api; Secure"),
        ];
        store.set_cookies(&mut headers.iter(), &url);
        assert_eq!(store.cookies(&url), Some(HeaderValue::from_static("__oailb=route")));
        for outside in [
            "http://chatgpt.com/backend-api/codex/responses",
            "https://chatgpt.com/",
            "https://other.chatgpt.com/backend-api/codex/responses",
            "https://chatgpt.com.evil.test/backend-api",
        ] {
            assert_eq!(store.cookies(&Url::parse(outside).expect("test URL")), None);
        }
        // Independent proxy clients must not share a routing jar.
        assert_eq!(ChatGptCookies::default().cookies(&url), None);
        let expired = HeaderValue::from_static("__oailb=; Path=/backend-api; Secure; Max-Age=0");
        store.set_cookies(&mut std::iter::once(&expired), &url);
        assert_eq!(store.cookies(&url), None);
    }
}
