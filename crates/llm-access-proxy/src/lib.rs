//! Embeddable provider reverse-proxy runtimes for llm-access.
//!
//! Hosts that only want Codex should depend on this crate (and
//! `llm-access-core`) and supply a [`store::CodexControlStore`] implementation.
//! The official StaticFlow product remains the batteries-included host in
//! `llm-access`.

#![allow(
    missing_docs,
    reason = "extracted provider runtime preserves the existing surface during library extraction"
)]

pub mod activity;
mod adapters;
pub mod codex_refresh;
pub mod geoip;
pub mod kiro_headers;
pub mod kiro_latency;
pub mod kiro_models;
pub mod kiro_refresh;
pub mod moderation;
pub mod provider;
mod routes;
mod stack;

pub use activity::{RequestActivitySnapshot, RequestActivityTracker};
pub use adapters::{CodexControlAdapter, CodexRouteAdapter};
pub use geoip::GeoIpResolver;
pub use kiro_latency::{
    spawn_kiro_latency_refresher, KiroLatencyDimensionStat, KiroLatencyRanker,
    KiroLatencyRoutingSnapshot,
};
pub use kiro_models::{KiroModelRegistry, ManagedKiroModel};
pub use kiro_refresh::management_upstream_base_url;
pub use moderation::{ModerationGate, ModerationGateStats};
pub use provider::{
    codex_public_model_catalog_response, codex_upstream_base_url, compute_codex_upstream_url,
    default_codex_public_model_catalog_response, provider_entry, provider_entry_handler,
    resolve_codex_client_version, ProviderState,
};
pub use routes::{codex_provider_router, provider_router};
pub use stack::{ProxyStack, ProxyStackBuilder};

/// Serializes Codex upstream env mutation in tests.
pub static CODEX_UPSTREAM_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Serializes Kiro upstream env mutation in tests.
pub static KIRO_UPSTREAM_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub use llm_access_core::store::{
    Authenticator, CodexControlStore, CodexRouteSource, UsageEventSink, UsageRollupStore,
};
