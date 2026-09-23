//! Operator-synced upstream model-catalog persistence.

use anyhow::{anyhow, Context};
use async_trait::async_trait;
use llm_access_core::{
    provider::ProviderType,
    store::{AdminModelCatalogStore, UpstreamModelCatalog},
};

use super::PostgresControlRepository;

#[async_trait]
impl AdminModelCatalogStore for PostgresControlRepository {
    async fn get_upstream_model_catalog(
        &self,
        provider_type: ProviderType,
    ) -> anyhow::Result<Option<UpstreamModelCatalog>> {
        self.ensure_connection_alive()?;
        let row = self
            .client
            .query_opt(
                "SELECT catalog_json, etag, account_name, client_version, synced_at_ms
                 FROM llm_upstream_model_catalogs WHERE provider_type = $1",
                &[&provider_type.as_storage_str()],
            )
            .await
            .context("load postgres upstream model catalog")?;
        row.map(|row| {
            let catalog_json: String = row.get(0);
            Ok(UpstreamModelCatalog {
                provider_type,
                catalog: serde_json::from_str(&catalog_json).map_err(|err| {
                    anyhow!(
                        "persisted {} model catalog is not valid JSON: {err}",
                        provider_type.as_storage_str()
                    )
                })?,
                etag: row.get(1),
                account_name: row.get(2),
                client_version: row.get(3),
                synced_at_ms: row.get(4),
            })
        })
        .transpose()
    }

    async fn put_upstream_model_catalog(
        &self,
        catalog: &UpstreamModelCatalog,
    ) -> anyhow::Result<()> {
        self.ensure_connection_alive()?;
        let catalog_json =
            serde_json::to_string(&catalog.catalog).context("encode upstream model catalog")?;
        self.client
            .execute(
                "INSERT INTO llm_upstream_model_catalogs (
                     provider_type, catalog_json, etag, account_name, client_version, synced_at_ms
                 ) VALUES ($1, $2, $3, $4, $5, $6)
                 ON CONFLICT (provider_type) DO UPDATE SET
                     catalog_json = EXCLUDED.catalog_json,
                     etag = EXCLUDED.etag,
                     account_name = EXCLUDED.account_name,
                     client_version = EXCLUDED.client_version,
                     synced_at_ms = EXCLUDED.synced_at_ms",
                &[
                    &catalog.provider_type.as_storage_str(),
                    &catalog_json,
                    &catalog.etag,
                    &catalog.account_name,
                    &catalog.client_version,
                    &catalog.synced_at_ms,
                ],
            )
            .await
            .context("save postgres upstream model catalog")?;
        Ok(())
    }
}
