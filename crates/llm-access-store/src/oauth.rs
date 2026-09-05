//! Server-only managed OAuth credentials.

use std::fmt;

pub use llm_access_core::store::{OAuthBinding, OAuthProvider, OAuthSession};

/// Server-only credential; deliberately not serializable or printable.
#[derive(Clone)]
pub struct OAuthCredential {
    /// Non-secret session state.
    pub session: OAuthSession,
    /// Current credentials, read from the account while bound.
    pub auth_json: String,
    /// Effective account proxy, if bound.
    pub proxy: Option<llm_access_core::store::ProviderProxyConfig>,
}

impl fmt::Debug for OAuthCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OAuthCredential")
            .field("session_id", &self.session.id)
            .field("provider", &self.session.provider)
            .field("proxy_configured", &self.proxy.is_some())
            .finish_non_exhaustive()
    }
}
