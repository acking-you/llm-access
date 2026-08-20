//! Global Kiro model-profile persistence.

use anyhow::Context;
use async_trait::async_trait;
use llm_access_core::store::{
    AdminKiroModelProfile, AdminKiroModelStore, UpsertAdminKiroModelProfile,
};

use super::{PgRow, PostgresControlRepository};

const PROFILE_COLUMNS: &str = "model_id, kind, display_name, target_model_id, system_prompt, \
                               enabled, subtract_system_prompt_tokens, \
                               system_prompt_token_offset, created_at_ms, updated_at_ms";

fn profile_from_row(row: &PgRow) -> AdminKiroModelProfile {
    AdminKiroModelProfile {
        model_id: row.get(0),
        kind: row.get(1),
        display_name: row.get(2),
        target_model_id: row.get(3),
        system_prompt: row.get(4),
        enabled: row.get(5),
        subtract_system_prompt_tokens: row.get(6),
        system_prompt_token_offset: row.get::<_, i64>(7).max(0) as u64,
        created_at_ms: row.get(8),
        updated_at_ms: row.get(9),
    }
}

#[async_trait]
impl AdminKiroModelStore for PostgresControlRepository {
    async fn list_admin_kiro_model_profiles(&self) -> anyhow::Result<Vec<AdminKiroModelProfile>> {
        self.ensure_connection_alive()?;
        let rows = self
            .client
            .query(
                &format!("SELECT {PROFILE_COLUMNS} FROM llm_kiro_model_profiles ORDER BY model_id"),
                &[],
            )
            .await
            .context("list postgres Kiro model profiles")?;
        Ok(rows.iter().map(profile_from_row).collect())
    }

    async fn upsert_admin_kiro_model_profile(
        &self,
        profile: UpsertAdminKiroModelProfile,
    ) -> anyhow::Result<AdminKiroModelProfile> {
        self.ensure_connection_alive()?;
        let row = self
            .client
            .query_one(
                &format!(
                    "INSERT INTO llm_kiro_model_profiles (
                         model_id, kind, display_name, target_model_id, system_prompt, enabled,
                         subtract_system_prompt_tokens, system_prompt_token_offset,
                         created_at_ms, updated_at_ms
                     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                     ON CONFLICT (model_id) DO UPDATE SET
                         kind = EXCLUDED.kind,
                         display_name = EXCLUDED.display_name,
                         target_model_id = EXCLUDED.target_model_id,
                         system_prompt = EXCLUDED.system_prompt,
                         enabled = EXCLUDED.enabled,
                         subtract_system_prompt_tokens = EXCLUDED.subtract_system_prompt_tokens,
                         system_prompt_token_offset = EXCLUDED.system_prompt_token_offset,
                         updated_at_ms = EXCLUDED.updated_at_ms
                     RETURNING {PROFILE_COLUMNS}"
                ),
                &[
                    &profile.model_id,
                    &profile.kind,
                    &profile.display_name,
                    &profile.target_model_id,
                    &profile.system_prompt,
                    &profile.enabled,
                    &profile.subtract_system_prompt_tokens,
                    &(profile.system_prompt_token_offset as i64),
                    &profile.created_at_ms,
                    &profile.updated_at_ms,
                ],
            )
            .await
            .context("upsert postgres Kiro model profile")?;
        Ok(profile_from_row(&row))
    }

    async fn delete_admin_kiro_model_profile(
        &self,
        model_id: &str,
    ) -> anyhow::Result<Option<AdminKiroModelProfile>> {
        self.ensure_connection_alive()?;
        let row = self
            .client
            .query_opt(
                &format!(
                    "DELETE FROM llm_kiro_model_profiles WHERE model_id = $1 RETURNING \
                     {PROFILE_COLUMNS}"
                ),
                &[&model_id],
            )
            .await
            .context("delete postgres Kiro model profile")?;
        Ok(row.as_ref().map(profile_from_row))
    }
}
