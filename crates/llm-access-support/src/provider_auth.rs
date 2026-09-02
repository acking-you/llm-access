//! Shared provider key authentication and authorization.
//!
//! Provider data planes may keep their own account selection and wire protocol,
//! but key parsing, status, route ownership, and quota checks must stay
//! identical across processes.

use http::{header, HeaderMap};
use llm_access_core::{
    provider::{ProtocolFamily, ProviderType},
    store::{AuthenticatedKey, ControlStore},
};

/// Route ownership required by a provider data plane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderAccessRequirement {
    /// Provider type required by the route, or any provider for neutral routes.
    pub provider_type: Option<ProviderType>,
    /// Protocol family required by the route, or any family for neutral routes.
    pub protocol_family: Option<ProtocolFamily>,
    /// Whether Anthropic's `x-api-key` credential form is accepted.
    pub allow_x_api_key: bool,
}

/// Successfully authenticated request identity.
#[derive(Debug, Clone)]
pub struct AuthenticatedProviderRequest {
    /// Shared key record resolved from the credential.
    pub key: AuthenticatedKey,
    /// Presented secret retained for provider-specific upstream handoff.
    pub secret: String,
}

/// Stable failures shared by every provider HTTP boundary.
#[derive(Debug)]
pub enum ProviderAuthError {
    /// No supported credential was presented.
    MissingSecret,
    /// The credential does not identify a key.
    InvalidSecret,
    /// The key exists but is not active.
    InactiveKey,
    /// The key belongs to another provider or protocol family.
    RouteMismatch,
    /// The key has no remaining billable quota.
    QuotaExhausted {
        /// Actual provider owning the exhausted key, if recognized.
        provider_type: Option<ProviderType>,
    },
    /// The shared control plane could not answer the authentication query.
    Backend(anyhow::Error),
}

/// Authenticate and authorize a request against the shared control plane.
pub async fn authenticate_provider_request(
    store: &dyn ControlStore,
    headers: &HeaderMap,
    requirement: ProviderAccessRequirement,
) -> Result<AuthenticatedProviderRequest, ProviderAuthError> {
    let secret = presented_secret(headers, requirement.allow_x_api_key)
        .ok_or(ProviderAuthError::MissingSecret)?
        .to_string();
    let key = store
        .authenticate_bearer_secret(&secret)
        .await
        .map_err(ProviderAuthError::Backend)?
        .ok_or(ProviderAuthError::InvalidSecret)?;
    validate_provider_key(&key, requirement)?;
    Ok(AuthenticatedProviderRequest {
        key,
        secret,
    })
}

/// Apply common key state, route ownership, and quota policy.
pub fn validate_provider_key(
    key: &AuthenticatedKey,
    requirement: ProviderAccessRequirement,
) -> Result<(), ProviderAuthError> {
    if key.status != "active" {
        return Err(ProviderAuthError::InactiveKey);
    }
    if !key_matches_requirement(key, requirement) {
        return Err(ProviderAuthError::RouteMismatch);
    }
    if key.remaining_billable() <= 0 {
        return Err(ProviderAuthError::QuotaExhausted {
            provider_type: ProviderType::from_storage_str(&key.provider_type),
        });
    }
    Ok(())
}

/// Check route ownership without applying status or quota policy.
pub fn key_matches_requirement(
    key: &AuthenticatedKey,
    requirement: ProviderAccessRequirement,
) -> bool {
    (requirement.provider_type.is_none()
        || ProviderType::from_storage_str(&key.provider_type) == requirement.provider_type)
        && (requirement.protocol_family.is_none()
            || ProtocolFamily::from_storage_str(&key.protocol_family)
                == requirement.protocol_family)
}

/// Resolve either an Anthropic `x-api-key` or a bearer secret.
pub fn presented_secret(headers: &HeaderMap, allow_x_api_key: bool) -> Option<&str> {
    if allow_x_api_key {
        non_empty_header(headers, "x-api-key").or_else(|| bearer_secret(headers))
    } else {
        bearer_secret(headers)
    }
}

fn non_empty_header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get(name)?
        .to_str()
        .ok()
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn bearer_secret(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    scheme
        .eq_ignore_ascii_case("bearer")
        .then_some(token.trim())
        .filter(|token| !token.is_empty())
}

#[cfg(test)]
mod tests {
    use http::{header, HeaderMap, HeaderValue};

    use super::presented_secret;

    #[test]
    fn anthropic_key_precedes_bearer_when_allowed() {
        let mut headers = HeaderMap::new();
        headers.insert("x-api-key", HeaderValue::from_static("anthropic-secret"));
        headers.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer bearer-secret"));

        assert_eq!(presented_secret(&headers, true), Some("anthropic-secret"));
        assert_eq!(presented_secret(&headers, false), Some("bearer-secret"));
    }

    #[test]
    fn malformed_or_empty_credentials_are_rejected() {
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, HeaderValue::from_static("Basic secret"));
        assert_eq!(presented_secret(&headers, true), None);

        headers.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer   "));
        assert_eq!(presented_secret(&headers, false), None);
    }
}
