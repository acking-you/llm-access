//! Shared HTTP transport helpers for provider clients.
//!
//! Control-plane code resolves proxy inheritance and bindings into a
//! [`ProviderProxyConfig`]. Provider-specific clients only apply that resolved
//! value to their own timeout, redirect, and connection-pool settings.

use llm_access_core::store::ProviderProxyConfig;

/// Apply an already-resolved provider proxy to a reqwest client builder.
///
/// `None` intentionally keeps reqwest's normal environment/system-proxy
/// behavior. This matches the established llm-access provider-client path.
pub fn apply_provider_proxy(
    mut builder: reqwest::ClientBuilder,
    proxy: Option<&ProviderProxyConfig>,
) -> anyhow::Result<reqwest::ClientBuilder> {
    if let Some(proxy_config) = proxy {
        let mut configured = reqwest::Proxy::all(&proxy_config.proxy_url)?;
        if let Some(username) = proxy_config.proxy_username.as_deref() {
            configured = configured
                .basic_auth(username, proxy_config.proxy_password.as_deref().unwrap_or_default());
        }
        builder = builder.proxy(configured);
    }
    Ok(builder
        .cookie_provider(std::sync::Arc::new(crate::chatgpt_cookies::ChatGptCookies::default())))
}

#[cfg(test)]
mod tests {
    use llm_access_core::store::ProviderProxyConfig;

    use super::apply_provider_proxy;

    #[test]
    fn resolved_proxy_rejects_an_invalid_url() {
        let proxy = ProviderProxyConfig {
            proxy_url: ":invalid".into(),
            proxy_username: None,
            proxy_password: None,
        };
        assert!(apply_provider_proxy(reqwest::Client::builder(), Some(&proxy)).is_err());
    }

    #[test]
    fn no_resolved_proxy_preserves_the_builder() {
        assert!(apply_provider_proxy(reqwest::Client::builder(), None)
            .and_then(|builder| builder.build().map_err(Into::into))
            .is_ok());
    }
}
