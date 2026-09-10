//! Process-memory storage for allowlisted ChatGPT infrastructure cookies.

use reqwest::{
    cookie::{CookieStore, Jar},
    header::HeaderValue,
    Url,
};

#[derive(Debug, Default)]
pub(crate) struct ChatGptCookies(Jar);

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
