//! Transport shared by service discovery and custom fallback inference.
//! Authentication stays explicit; never forward managed-provider trust headers.
use std::time::Duration;

use llm_access_core::store::FallbackServiceProtocol;

pub(crate) static CLIENT: std::sync::LazyLock<reqwest::Client> = std::sync::LazyLock::new(|| {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .pool_idle_timeout(std::time::Duration::from_secs(600))
        .pool_max_idle_per_host(4)
        .tcp_keepalive(std::time::Duration::from_secs(30))
        .build()
        .expect("moderation fallback client should build")
});

pub(crate) fn endpoint_url(base: &str, endpoint: &str) -> Result<String, String> {
    let mut url = url::Url::parse(base).map_err(|_| "Invalid custom service base URL")?;
    let path = url.path().trim_end_matches('/');
    let path = if path.is_empty() { "/v1" } else { path };
    url.set_path(&format!("{path}/{endpoint}"));
    Ok(url.to_string())
}

pub(crate) fn authenticate(
    request: reqwest::RequestBuilder,
    protocol: FallbackServiceProtocol,
    api_key: &str,
) -> reqwest::RequestBuilder {
    match protocol {
        FallbackServiceProtocol::AnthropicMessages => request
            .header("x-api-key", api_key)
            .header("anthropic-version", "2023-06-01"),
        _ => request.bearer_auth(api_key),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn api_base_path_is_preserved_without_duplicate_version() {
        assert_eq!(
            endpoint_url("https://example.test", "responses").expect("valid test fixture"),
            "https://example.test/v1/responses"
        );
        assert_eq!(
            endpoint_url("https://example.test/proxy/v1/", "chat/completions")
                .expect("valid test fixture"),
            "https://example.test/proxy/v1/chat/completions"
        );
    }
}
