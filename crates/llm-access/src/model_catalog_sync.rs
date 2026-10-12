//! Operator-triggered sync of provider model catalogs.
//!
//! A sync calls the provider's upstream model-listing API with the service's
//! current client identity, merges the response into the persisted catalog,
//! and installs the result into the provider's model registry. Models are
//! never removed by a sync. Other nodes load the persisted catalog when they
//! next start.

use std::time::Duration;

use anyhow::{anyhow, bail, Context};
use llm_access_codex::models::{
    codex_model_catalog_models, install_synced_model_catalog, merge_synced_model_catalog,
    CodexModelCatalogModel,
};
use llm_access_core::{
    provider::ProviderType,
    store::{AdminModelCatalogStore, ProviderKiroRoute, ProviderRouteStore, UpstreamModelCatalog},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Mutex;

use crate::{
    admin::now_ms,
    kiro_models::{bundled_kiro_aliases, KiroUpstreamModel},
    provider::{
        codex_upstream_base_url, fetch_codex_model_catalog, fetch_kiro_model_catalog_for_sync,
        resolve_codex_client_version, ListAvailableModelsResponse,
    },
    HttpState,
};

const SYNC_TIMEOUT: Duration = Duration::from_secs(30);
const KIRO_SYNC_ACCOUNT_ATTEMPTS: usize = 3;
static CODEX_SYNC: Mutex<()> = Mutex::const_new(());
static KIRO_SYNC: Mutex<()> = Mutex::const_new(());

/// Why a model-catalog sync did not complete.
#[derive(Debug)]
pub(crate) enum ModelCatalogSyncError {
    /// The operator named an account that does not exist.
    AccountNotFound(String),
    /// No usable account can call the upstream API.
    NoAccount(&'static str),
    /// The upstream API failed or returned an unusable catalog.
    Upstream(anyhow::Error),
    /// Local persistence or registry installation failed.
    Internal(anyhow::Error),
}

/// Result of one completed sync.
#[derive(Debug, Serialize)]
pub(crate) struct ModelCatalogSyncOutcome {
    /// Account whose credentials fetched the catalog.
    account_name: String,
    /// Client version sent upstream, when the provider versions its catalog.
    client_version: Option<String>,
    synced_at_ms: i64,
    /// Model ids in the fresh upstream response.
    fetched_models: Vec<String>,
    /// Models the catalog did not contain before.
    added: Vec<String>,
    /// Known models whose catalog entry changed.
    updated: Vec<String>,
}

/// Provenance of the persisted synced catalog.
#[derive(Debug, Serialize)]
pub(crate) struct ModelCatalogSyncInfo {
    account_name: String,
    client_version: Option<String>,
    etag: Option<String>,
    synced_at_ms: i64,
}

impl From<&UpstreamModelCatalog> for ModelCatalogSyncInfo {
    fn from(catalog: &UpstreamModelCatalog) -> Self {
        Self {
            account_name: catalog.account_name.clone(),
            client_version: catalog.client_version.clone(),
            etag: catalog.etag.clone(),
            synced_at_ms: catalog.synced_at_ms,
        }
    }
}

/// Codex registry contents plus the last sync.
#[derive(Debug, Serialize)]
pub(crate) struct CodexModelCatalogView {
    sync: Option<ModelCatalogSyncInfo>,
    models: Vec<CodexModelCatalogModel>,
}

/// Persisted Kiro catalog plus how each upstream model is routed.
#[derive(Debug, Serialize)]
pub(crate) struct KiroModelCatalogView {
    sync: Option<ModelCatalogSyncInfo>,
    default_model_id: Option<String>,
    models: Vec<KiroCatalogModelView>,
}

/// One model of the persisted Kiro catalog.
#[derive(Debug, Serialize)]
pub(crate) struct KiroCatalogModelView {
    model_id: String,
    model_name: Option<String>,
    model_provider: Option<String>,
    description: Option<String>,
    rate_multiplier: Option<f64>,
    rate_unit: Option<String>,
    max_input_tokens: Option<u64>,
    max_output_tokens: Option<u64>,
    /// Bundled model ids that already route to this model. Empty when the
    /// model is registered as its own built-in entry.
    covered_by: Vec<&'static str>,
}

/// The Codex registry and the provenance of its synced catalog.
pub(crate) async fn codex_model_catalog_view(
    store: &dyn AdminModelCatalogStore,
) -> anyhow::Result<CodexModelCatalogView> {
    let stored = store
        .get_upstream_model_catalog(ProviderType::Codex)
        .await?;
    Ok(CodexModelCatalogView {
        sync: stored.as_ref().map(Into::into),
        models: codex_model_catalog_models()?,
    })
}

/// The persisted Kiro catalog and how its models are routed.
pub(crate) async fn kiro_model_catalog_view(
    store: &dyn AdminModelCatalogStore,
) -> anyhow::Result<KiroModelCatalogView> {
    let stored = store.get_upstream_model_catalog(ProviderType::Kiro).await?;
    let catalog = stored
        .as_ref()
        .map(|stored| parse_kiro_catalog(&stored.catalog))
        .transpose()?
        .unwrap_or_default();
    Ok(KiroModelCatalogView {
        sync: stored.as_ref().map(Into::into),
        default_model_id: catalog.default_model_id,
        models: catalog
            .models
            .into_iter()
            .map(|model| KiroCatalogModelView {
                covered_by: bundled_kiro_aliases(&model.model_id),
                max_input_tokens: model
                    .token_limits
                    .as_ref()
                    .and_then(|limits| limits.max_input_tokens),
                max_output_tokens: model
                    .token_limits
                    .as_ref()
                    .and_then(|limits| limits.max_output_tokens),
                model_id: model.model_id,
                model_name: model.model_name,
                model_provider: model.model_provider,
                description: model.description,
                rate_multiplier: model.rate_multiplier,
                rate_unit: model.rate_unit,
            })
            .collect(),
    })
}

/// Fetch the upstream Codex `/models` catalog at the server's client version
/// and install it. Without an account name, the preferred public account is
/// used.
pub(crate) async fn sync_codex_model_catalog(
    state: &HttpState,
    account_name: Option<&str>,
) -> Result<ModelCatalogSyncOutcome, ModelCatalogSyncError> {
    let _sync = CODEX_SYNC.lock().await;
    let route = match account_name {
        Some(name) => state
            .admin_codex_account_store
            .resolve_admin_codex_account_route(name)
            .await
            .map_err(ModelCatalogSyncError::Internal)?
            .ok_or_else(|| ModelCatalogSyncError::AccountNotFound(name.to_string()))?,
        None => crate::public::select_public_codex_route(
            state.public_status_store.as_ref(),
            state.admin_codex_account_store.as_ref(),
        )
        .await
        .map_err(ModelCatalogSyncError::Internal)?
        .ok_or(ModelCatalogSyncError::NoAccount(
            "No active Codex account is available to fetch the model catalog",
        ))?,
    };
    let config = state
        .admin_config_store
        .get_admin_runtime_config()
        .await
        .map_err(ModelCatalogSyncError::Internal)?;
    let client_version = resolve_codex_client_version(Some(&config.codex_client_version));
    let (fetched, etag) = tokio::time::timeout(
        SYNC_TIMEOUT,
        fetch_codex_model_catalog(
            &route,
            state.provider_state.route_store(),
            &codex_upstream_base_url(),
            &client_version,
        ),
    )
    .await
    .map_err(|_| anyhow!("upstream Codex model catalog request timed out"))
    .and_then(|result| result)
    .with_context(|| format!("fetch the Codex model catalog via `{}`", route.account_name))
    .map_err(ModelCatalogSyncError::Upstream)?;

    let previous = state
        .admin_model_catalog_store
        .get_upstream_model_catalog(ProviderType::Codex)
        .await
        .map_err(ModelCatalogSyncError::Internal)?;
    let merged =
        merge_synced_model_catalog(previous.as_ref().map(|stored| &stored.catalog), &fetched)
            .map_err(ModelCatalogSyncError::Upstream)?;
    let update =
        install_synced_model_catalog(&merged.catalog).map_err(ModelCatalogSyncError::Internal)?;
    let synced = UpstreamModelCatalog {
        provider_type: ProviderType::Codex,
        catalog: merged.catalog,
        etag,
        account_name: route.account_name,
        client_version: Some(client_version),
        synced_at_ms: now_ms(),
    };
    persist_synced_catalog(state.admin_model_catalog_store.as_ref(), &synced).await?;
    tracing::info!(
        account = %synced.account_name,
        added = ?update.added,
        updated = ?update.updated,
        "synced the Codex model catalog"
    );
    Ok(ModelCatalogSyncOutcome {
        account_name: synced.account_name,
        client_version: synced.client_version,
        synced_at_ms: synced.synced_at_ms,
        fetched_models: merged.fetched_models,
        added: update.added,
        updated: update.updated,
    })
}

/// Fetch the upstream Kiro `List-Available-Models` catalog and install its
/// models. Without an account name, the first enabled accounts are tried in
/// name order.
pub(crate) async fn sync_kiro_model_catalog(
    state: &HttpState,
    account_name: Option<&str>,
) -> Result<ModelCatalogSyncOutcome, ModelCatalogSyncError> {
    let _sync = KIRO_SYNC.lock().await;
    let route_store = state.provider_state.route_store();
    let (account_name, fetched) = match account_name {
        Some(name) => {
            let route = state
                .admin_kiro_account_store
                .resolve_admin_kiro_account_route(name)
                .await
                .map_err(ModelCatalogSyncError::Internal)?
                .ok_or_else(|| ModelCatalogSyncError::AccountNotFound(name.to_string()))?;
            let catalog = fetch_kiro_catalog(&route, route_store.as_ref())
                .await
                .map_err(ModelCatalogSyncError::Upstream)?;
            (route.account_name, catalog)
        },
        None => fetch_kiro_catalog_from_any_account(state, route_store.as_ref()).await?,
    };

    let previous = state
        .admin_model_catalog_store
        .get_upstream_model_catalog(ProviderType::Kiro)
        .await
        .map_err(ModelCatalogSyncError::Internal)?
        .map(|stored| parse_kiro_catalog(&stored.catalog))
        .transpose()
        .map_err(ModelCatalogSyncError::Internal)?;
    let merged = merge_kiro_catalog(previous, fetched).map_err(ModelCatalogSyncError::Upstream)?;
    let synced_at_ms = now_ms();
    state
        .kiro_model_registry
        .replace_upstream_models(kiro_upstream_models(&merged.catalog, synced_at_ms))
        .map_err(ModelCatalogSyncError::Upstream)?;
    let synced = UpstreamModelCatalog {
        provider_type: ProviderType::Kiro,
        catalog: serde_json::to_value(&merged.catalog)
            .context("encode the Kiro model catalog")
            .map_err(ModelCatalogSyncError::Internal)?,
        etag: None,
        account_name,
        client_version: None,
        synced_at_ms,
    };
    persist_synced_catalog(state.admin_model_catalog_store.as_ref(), &synced).await?;
    tracing::info!(
        account = %synced.account_name,
        added = ?merged.added,
        updated = ?merged.updated,
        "synced the Kiro model catalog"
    );
    Ok(ModelCatalogSyncOutcome {
        account_name: synced.account_name,
        client_version: None,
        synced_at_ms,
        fetched_models: merged.fetched_models,
        added: merged.added,
        updated: merged.updated,
    })
}

/// Install the persisted Codex catalog into the process-wide registry.
pub(crate) fn restore_codex_model_catalog(
    stored: Option<&UpstreamModelCatalog>,
) -> anyhow::Result<()> {
    if let Some(stored) = stored {
        install_synced_model_catalog(&stored.catalog)
            .context("install the persisted Codex model catalog")?;
    }
    Ok(())
}

/// Upstream models of the persisted Kiro catalog, for seeding the registry.
pub(crate) fn persisted_kiro_upstream_models(
    stored: Option<&UpstreamModelCatalog>,
) -> anyhow::Result<Vec<KiroUpstreamModel>> {
    let Some(stored) = stored else {
        return Ok(Vec::new());
    };
    Ok(kiro_upstream_models(&parse_kiro_catalog(&stored.catalog)?, stored.synced_at_ms))
}

async fn persist_synced_catalog(
    store: &dyn AdminModelCatalogStore,
    catalog: &UpstreamModelCatalog,
) -> Result<(), ModelCatalogSyncError> {
    store
        .put_upstream_model_catalog(catalog)
        .await
        .context("the synced model catalog is live on this node but was not persisted")
        .map_err(ModelCatalogSyncError::Internal)
}

async fn fetch_kiro_catalog_from_any_account(
    state: &HttpState,
    route_store: &dyn ProviderRouteStore,
) -> Result<(String, ListAvailableModelsResponse), ModelCatalogSyncError> {
    let mut targets = state
        .admin_kiro_account_store
        .list_kiro_status_refresh_targets()
        .await
        .map_err(ModelCatalogSyncError::Internal)?;
    targets.retain(|target| !target.disabled);
    targets.sort_by(|left, right| left.name.cmp(&right.name));
    let mut attempts = 0;
    let mut last_error = None;
    for target in targets {
        if attempts == KIRO_SYNC_ACCOUNT_ATTEMPTS {
            break;
        }
        let Some(route) = route_store
            .resolve_kiro_account_route(&target.name)
            .await
            .map_err(ModelCatalogSyncError::Internal)?
        else {
            continue;
        };
        attempts += 1;
        match fetch_kiro_catalog(&route, route_store).await {
            Ok(catalog) => return Ok((route.account_name, catalog)),
            Err(error) => {
                tracing::warn!(
                    account = %route.account_name,
                    error = %format!("{error:#}"),
                    "Kiro model catalog sync attempt failed"
                );
                last_error = Some(error);
            },
        }
    }
    Err(last_error.map_or(
        ModelCatalogSyncError::NoAccount(
            "No active Kiro account is available to fetch the model catalog",
        ),
        ModelCatalogSyncError::Upstream,
    ))
}

async fn fetch_kiro_catalog(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
) -> anyhow::Result<ListAvailableModelsResponse> {
    tokio::time::timeout(SYNC_TIMEOUT, fetch_kiro_model_catalog_for_sync(route, route_store))
        .await
        .map_err(|_| anyhow!("Kiro List-Available-Models timed out"))
        .and_then(|result| result)
        .with_context(|| format!("fetch the Kiro model catalog via `{}`", route.account_name))
}

fn parse_kiro_catalog(value: &Value) -> anyhow::Result<ListAvailableModelsResponse> {
    ListAvailableModelsResponse::deserialize(value)
        .context("decode the persisted Kiro model catalog")
}

#[derive(Debug)]
struct MergedKiroCatalog {
    catalog: ListAvailableModelsResponse,
    fetched_models: Vec<String>,
    added: Vec<String>,
    updated: Vec<String>,
}

/// Merge a fresh Kiro catalog into the persisted one: fresh entries replace
/// same-id predecessors and no model is removed.
fn merge_kiro_catalog(
    previous: Option<ListAvailableModelsResponse>,
    fetched: ListAvailableModelsResponse,
) -> anyhow::Result<MergedKiroCatalog> {
    if fetched.models.is_empty() {
        bail!("Kiro model catalog contains no models");
    }
    let mut merged = MergedKiroCatalog {
        catalog: previous.unwrap_or_default(),
        fetched_models: Vec::new(),
        added: Vec::new(),
        updated: Vec::new(),
    };
    for mut model in fetched.models {
        model.model_id = model.model_id.trim().to_string();
        if merged.fetched_models.contains(&model.model_id) {
            continue;
        }
        merged.fetched_models.push(model.model_id.clone());
        match merged
            .catalog
            .models
            .iter_mut()
            .find(|known| known.model_id == model.model_id)
        {
            Some(known) => {
                if *known != model {
                    merged.updated.push(model.model_id.clone());
                    *known = model;
                }
            },
            None => {
                merged.added.push(model.model_id.clone());
                merged.catalog.models.push(model);
            },
        }
    }
    if fetched.default_model_id.is_some() {
        merged.catalog.default_model_id = fetched.default_model_id;
    }
    Ok(merged)
}

fn kiro_upstream_models(
    catalog: &ListAvailableModelsResponse,
    synced_at_ms: i64,
) -> Vec<KiroUpstreamModel> {
    catalog
        .models
        .iter()
        .map(|model| KiroUpstreamModel {
            model_id: model.model_id.clone(),
            display_name: model
                .model_name
                .as_deref()
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .unwrap_or(&model.model_id)
                .to_string(),
            created: synced_at_ms.div_euclid(1_000),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn kiro_catalog(value: Value) -> ListAvailableModelsResponse {
        serde_json::from_value(value).expect("catalog")
    }

    #[test]
    fn kiro_catalog_merge_adds_and_replaces_without_removing() {
        let previous = kiro_catalog(json!({
            "models": [
                {"modelId": "claude-lyric-1", "modelName": "Lyric", "rateMultiplier": 1.0},
                {"modelId": "claude-old", "modelName": "Old"}
            ],
            "defaultModel": {"modelId": "claude-old"}
        }));
        let fetched = kiro_catalog(json!({
            "models": [
                {"modelId": " claude-lyric-1 ", "modelName": "Lyric", "rateMultiplier": 1.5},
                {"modelId": "claude-new", "modelName": "  "},
                {"modelId": "claude-new", "modelName": "Duplicate"}
            ],
            "nextToken": "ignored"
        }));

        let merged = merge_kiro_catalog(Some(previous), fetched).expect("merge");

        assert_eq!(merged.fetched_models, ["claude-lyric-1", "claude-new"]);
        assert_eq!(merged.added, ["claude-new"]);
        assert_eq!(merged.updated, ["claude-lyric-1"]);
        assert_eq!(merged.catalog.default_model_id.as_deref(), Some("claude-old"));
        let ids = merged
            .catalog
            .models
            .iter()
            .map(|model| model.model_id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(ids, ["claude-lyric-1", "claude-old", "claude-new"]);
        assert_eq!(merged.catalog.models[0].rate_multiplier, Some(1.5));

        let persisted = serde_json::to_value(&merged.catalog).expect("encode");
        assert!(persisted.get("nextToken").is_none());
        let stored = UpstreamModelCatalog {
            provider_type: ProviderType::Kiro,
            catalog: persisted,
            etag: None,
            account_name: "kiro-a".to_string(),
            client_version: None,
            synced_at_ms: 1_800_000_000_123,
        };
        let models = persisted_kiro_upstream_models(Some(&stored)).expect("restore");
        assert_eq!(models.len(), 3);
        assert_eq!(models[2].display_name, "claude-new");
        assert_eq!(models[0].created, 1_800_000_000);
    }

    #[test]
    fn kiro_catalog_merge_rejects_an_empty_response() {
        assert!(merge_kiro_catalog(None, ListAvailableModelsResponse::default()).is_err());
    }
}
