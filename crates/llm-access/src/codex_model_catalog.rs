//! Keeps the in-process Codex model registry in step with the upstream catalog.
//!
//! Every node owns its registry, so this refresher runs on every node rather
//! than on the primary-only background status scheduler.

use std::{sync::Arc, time::Duration};

use anyhow::Context;
use llm_access_codex::models::CodexModelCatalogUpdate;
use llm_access_core::store::{
    AdminCodexAccountStore, AdminConfigStore, ProviderRouteStore, PublicStatusStore,
};

use crate::{runtime::LlmAccessRuntime, HttpState};

// Matches the Codex app-server models refresh cadence.
const REFRESH_INTERVAL: Duration = Duration::from_secs(270);
const RETRY_INTERVAL: Duration = Duration::from_secs(60);
const REFRESH_TIMEOUT: Duration = Duration::from_secs(30);

/// Stores needed to fetch the upstream catalog through an active Codex account.
#[derive(Clone)]
pub(crate) struct CodexModelCatalogRefresher {
    admin_config_store: Arc<dyn AdminConfigStore>,
    public_status_store: Arc<dyn PublicStatusStore>,
    admin_codex_account_store: Arc<dyn AdminCodexAccountStore>,
    route_store: Arc<dyn ProviderRouteStore>,
}

impl CodexModelCatalogRefresher {
    pub(crate) fn from_runtime(runtime: &LlmAccessRuntime) -> Self {
        Self {
            admin_config_store: runtime.admin_config_store(),
            public_status_store: runtime.public_status_store(),
            admin_codex_account_store: runtime.admin_codex_account_store(),
            route_store: runtime.provider_route_store(),
        }
    }

    pub(crate) fn from_http_state(state: &HttpState) -> Self {
        Self {
            admin_config_store: Arc::clone(&state.admin_config_store),
            public_status_store: Arc::clone(&state.public_status_store),
            admin_codex_account_store: Arc::clone(&state.admin_codex_account_store),
            route_store: state.provider_state.route_store(),
        }
    }

    /// Merge one upstream catalog into the registry. `None` means no active
    /// Codex account is available to fetch it.
    pub(crate) async fn refresh_once(&self) -> anyhow::Result<Option<CodexModelCatalogUpdate>> {
        let config = self.admin_config_store.get_admin_runtime_config().await?;
        let Some(route) = crate::public::select_public_codex_route(
            self.public_status_store.as_ref(),
            self.admin_codex_account_store.as_ref(),
        )
        .await?
        else {
            return Ok(None);
        };
        let update = tokio::time::timeout(
            REFRESH_TIMEOUT,
            crate::provider::refresh_codex_model_registry(
                &route,
                Arc::clone(&self.route_store),
                &crate::provider::codex_upstream_base_url(),
                &config.codex_client_version,
            ),
        )
        .await
        .context("upstream Codex model catalog request timed out")?
        .with_context(|| {
            format!("failed to refresh the model catalog via `{}`", route.account_name)
        })?;
        Ok(Some(update))
    }

    /// Refresh immediately, then periodically for the life of the process.
    pub(crate) fn spawn(self) {
        tokio::spawn(async move {
            loop {
                let delay = match self.refresh_once().await {
                    Ok(Some(_)) => REFRESH_INTERVAL,
                    Ok(None) => {
                        tracing::debug!("no active Codex account for the model catalog refresh");
                        RETRY_INTERVAL
                    },
                    Err(error) => {
                        tracing::warn!(
                            error = %format!("{error:#}"),
                            "failed to refresh the Codex model registry"
                        );
                        RETRY_INTERVAL
                    },
                };
                tokio::time::sleep(delay).await;
            }
        });
    }
}
