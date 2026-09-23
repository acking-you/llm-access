//! Provider model catalogs synced from upstream model-listing APIs.

use crate::provider::ProviderType;

/// Latest upstream model catalog persisted for one provider. It seeds the
/// provider's model registry at startup and changes only through an explicit
/// operator sync.
#[derive(Debug, Clone, PartialEq)]
pub struct UpstreamModelCatalog {
    /// Provider whose model-listing API produced the catalog.
    pub provider_type: ProviderType,
    /// Provider-native catalog document, merged across syncs.
    pub catalog: serde_json::Value,
    /// ETag reported with the last fetch.
    pub etag: Option<String>,
    /// Account whose credentials fetched the last catalog.
    pub account_name: String,
    /// Client version sent with the last fetch, for providers that use one.
    pub client_version: Option<String>,
    /// Unix milliseconds of the last successful sync.
    pub synced_at_ms: i64,
}
