//! Memory apply helpers invoked from mutation sites after Postgres COMMIT.

use llm_access_core::store::{self as core_store, AdminKiroStatusCacheUpdate};

use super::{
    cache_convert::{build_cached_kiro_account_view, cached_codex_account_view_from_row},
    dispatch::{codex_entry_from_view, key_entry_from_bundle, kiro_entry_from_view},
    json::decode_optional_json,
    PostgresControlRepository,
};
use crate::{local_dispatch_cache::TokenEntry, records::KeyBundle};

impl PostgresControlRepository {
    pub(super) fn apply_local_key_upsert(&self, bundle: &KeyBundle) {
        let Some(cache) = self.local_dispatch() else {
            return;
        };
        let auto_names =
            decode_optional_json::<Vec<String>>(bundle.route.auto_account_names_json.as_deref())
                .unwrap_or_default();
        let selected = cache.expand_selected_account_names_for(
            &bundle.key.provider_type,
            bundle.route.route_strategy.as_deref().unwrap_or("auto"),
            bundle.route.account_group_id.as_deref(),
            bundle.route.fixed_account_name.as_deref(),
            &auto_names,
        );
        let (runtime, groups) = cache.runtime_and_groups();
        let entry = key_entry_from_bundle(bundle, selected, &runtime, &groups);
        cache.apply_key_upsert(entry);
    }

    pub(super) fn apply_local_key_delete(&self, bundle: &KeyBundle) {
        let Some(cache) = self.local_dispatch() else {
            return;
        };
        cache.apply_key_delete(&bundle.key.key_id, &bundle.key.key_hash, super::now_ms());
    }

    pub(super) async fn apply_local_kiro_account(&self, name: &str) {
        let Some(cache) = self.local_dispatch() else {
            return;
        };
        match self.load_local_kiro_account_apply(name).await {
            Ok(Some((entry, token))) => cache.apply_kiro_account_upsert(entry, token),
            Ok(None) => {
                cache.apply_account_delete(core_store::PROVIDER_KIRO, name, super::now_ms())
            },
            Err(err) => {
                tracing::warn!(account = %name, error = %err, "local dispatch kiro apply failed");
                cache.notify_hydrate();
            },
        }
    }

    pub(super) async fn apply_local_codex_account(&self, name: &str) {
        let Some(cache) = self.local_dispatch() else {
            return;
        };
        match self.load_local_codex_account_apply(name).await {
            Ok(Some((entry, token))) => cache.apply_codex_account_upsert(entry, token),
            Ok(None) => {
                cache.apply_account_delete(core_store::PROVIDER_CODEX, name, super::now_ms())
            },
            Err(err) => {
                tracing::warn!(account = %name, error = %err, "local dispatch codex apply failed");
                cache.notify_hydrate();
            },
        }
    }

    pub(super) fn apply_local_account_delete(&self, provider: &str, account_name: &str) {
        let Some(cache) = self.local_dispatch() else {
            return;
        };
        cache.apply_account_delete(provider, account_name, super::now_ms());
    }

    pub(super) fn apply_local_group_upsert(
        &self,
        group_id: String,
        account_names: Vec<String>,
        updated_at_ms: i64,
    ) {
        let Some(cache) = self.local_dispatch() else {
            return;
        };
        cache.apply_group_upsert(group_id, account_names, updated_at_ms);
    }

    pub(super) fn apply_local_group_delete(&self, provider: &str, group_id: &str) {
        let Some(cache) = self.local_dispatch() else {
            return;
        };
        cache.apply_group_delete(provider, group_id, super::now_ms());
    }

    pub(super) fn apply_local_kiro_status(&self, update: &AdminKiroStatusCacheUpdate) {
        let Some(cache) = self.local_dispatch() else {
            return;
        };
        cache.apply_kiro_status(update.clone());
    }

    pub(super) fn apply_local_runtime_config(&self, runtime: crate::records::RuntimeConfigRecord) {
        let Some(cache) = self.local_dispatch() else {
            return;
        };
        cache.apply_runtime_config(runtime);
    }

    pub(super) fn notify_local_hydrate(&self) {
        if let Some(cache) = self.local_dispatch() {
            cache.notify_hydrate();
        }
    }

    async fn load_local_kiro_account_apply(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<(crate::local_dispatch_cache::KiroRoutingEntry, Option<TokenEntry>)>>
    {
        let names = [name.to_string()];
        let Some(row) = self
            .list_kiro_route_candidate_rows_by_names(&names)
            .await?
            .into_iter()
            .next()
        else {
            return Ok(None);
        };
        if row.status != core_store::KEY_STATUS_ACTIVE || row.disabled {
            return Ok(None);
        }
        let status = self.get_kiro_cached_status_parts_row(name).await?;
        let proxy_context = self
            .load_provider_proxy_resolution_context(core_store::PROVIDER_KIRO)
            .await?;
        let view = build_cached_kiro_account_view(&row, status, &proxy_context, 0)?;
        let mut entry = kiro_entry_from_view(view);
        let mut auth = self
            .load_dispatch_account_auth(core_store::PROVIDER_KIRO, name)
            .await?;
        let token = auth.as_mut().map(|row| TokenEntry {
            auth_json: std::mem::take(&mut row.auth_json).into(),
            updated_at_ms: row.updated_at_ms,
            apply_seq: 0,
        });
        if let Some(auth) = auth {
            entry.account_updated_at_ms = auth.updated_at_ms;
            entry.last_refresh_at_ms = auth.last_refresh_at_ms;
            entry.status = auth.status;
            entry.last_error = auth.last_error;
            entry.profile_arn = auth.profile_arn.or(entry.profile_arn);
            entry.user_id = auth.user_id.or(entry.user_id);
        }
        Ok(Some((entry, token)))
    }

    async fn load_local_codex_account_apply(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<(crate::local_dispatch_cache::CodexRoutingEntry, Option<TokenEntry>)>>
    {
        let names = [name.to_string()];
        let Some(row) = self
            .list_codex_route_candidate_rows_by_names(&names)
            .await?
            .into_iter()
            .next()
        else {
            return Ok(None);
        };
        if row.status != core_store::KEY_STATUS_ACTIVE {
            return Ok(None);
        }
        let proxy_context = self
            .load_provider_proxy_resolution_context(core_store::PROVIDER_CODEX)
            .await?;
        let view = cached_codex_account_view_from_row(&row, 0, &proxy_context)?;
        let mut entry = codex_entry_from_view(view);
        let mut auth = self
            .load_dispatch_account_auth(core_store::PROVIDER_CODEX, name)
            .await?;
        let token = auth.as_mut().map(|row| TokenEntry {
            auth_json: std::mem::take(&mut row.auth_json).into(),
            updated_at_ms: row.updated_at_ms,
            apply_seq: 0,
        });
        if let Some(auth) = auth {
            entry.account_updated_at_ms = auth.updated_at_ms;
            entry.last_refresh_at_ms = auth.last_refresh_at_ms;
            entry.status = auth.status;
            entry.last_error = auth.last_error;
            entry.account_id = auth.account_id.or(entry.account_id);
        }
        Ok(Some((entry, token)))
    }
}
