//! Shared Valkey support for request-cache seeding, refresh inventory, and
//! incremental token reconciliation.
//!
//! PostgreSQL remains authoritative for full routing snapshots. The actor
//! never reconstructs a replica from independently expiring Valkey keys.
//!
//! Token catch-up uses `{prefix}:dispatch:token-dirty` as a bounded change
//! index, then point-loads those names from PostgreSQL. This keeps same-ms and
//! racing write-through updates authoritative without scanning either table.

use anyhow::Context;
use llm_access_core::store::{
    CodexStatusRefreshTarget, KiroStatusRefreshTarget, PROVIDER_CODEX, PROVIDER_KIRO,
};
use serde::de::DeserializeOwned;

use super::{
    super::PostgresControlRepository,
    convert::{
        access_token_from_auth_json, codex_snapshot_from_entry, codex_view_from_entry,
        kiro_snapshot_from_entry, kiro_view_from_entry,
    },
};
use crate::{
    local_dispatch_cache::{DispatchReplica, TokenEntry, TokenPlane},
    request_cache::{
        CachedAccountAuth, CachedCodexInventory, CachedCodexInventoryTarget, CachedKiroInventory,
        CachedKiroInventoryTarget, RequestCache,
    },
};

const AUTH_MIRROR_BUILD_BATCH: usize = 16;

impl PostgresControlRepository {
    pub(super) async fn mirror_dispatch_replica(
        &self,
        replica: &DispatchReplica,
        generations: (i64, i64),
    ) -> anyhow::Result<()> {
        let Some(cache) = self.request_cache.as_ref() else {
            return Ok(());
        };
        let (kiro_gen, codex_gen) = generations;
        let scope = self.proxy_scope.cache_key_segment();
        let mut kiro_views = Vec::new();
        let mut codex_views = Vec::new();
        // Auth payloads can be multi-megabyte. Build and publish small batches
        // instead of cloning the entire token plane into one temporary Vec.
        mirror_auth_tokens(cache, PROVIDER_KIRO, &replica.tokens.kiro_auth).await?;
        mirror_auth_tokens(cache, PROVIDER_CODEX, &replica.tokens.codex_auth).await?;
        for account in replica.routing.kiro_accounts.values() {
            kiro_views.push((
                cache.account_view_key(PROVIDER_KIRO, &account.account_name, scope),
                kiro_view_from_entry(account, kiro_gen),
                cache.account_view_ttl(PROVIDER_KIRO, &account.account_name, scope),
            ));
        }
        cache
            .set_json_many(&kiro_views)
            .await
            .context("local dispatch Valkey Kiro view mirror")?;
        for account in replica.routing.codex_accounts.values() {
            let access_token = replica
                .tokens
                .codex_auth
                .get(&account.account_name)
                .and_then(|token| access_token_from_auth_json(&token.auth_json));
            codex_views.push((
                cache.account_view_key(PROVIDER_CODEX, &account.account_name, scope),
                codex_view_from_entry(account, codex_gen, access_token),
                cache.account_view_ttl(PROVIDER_CODEX, &account.account_name, scope),
            ));
        }
        cache
            .set_json_many(&codex_views)
            .await
            .context("local dispatch Valkey Codex view mirror")?;
        let mut snapshots = Vec::new();
        for key in replica.routing.keys_by_id.values() {
            if key.provider_type == PROVIDER_KIRO {
                snapshots.push((
                    cache.request_snapshot_key(PROVIDER_KIRO, &key.key_id),
                    serde_json::to_value(kiro_snapshot_from_entry(key, kiro_gen))
                        .context("encode mirrored Kiro request snapshot")?,
                    cache.request_snapshot_ttl(PROVIDER_KIRO, &key.key_id),
                ));
            } else if key.provider_type == PROVIDER_CODEX {
                snapshots.push((
                    cache.request_snapshot_key(PROVIDER_CODEX, &key.key_id),
                    serde_json::to_value(codex_snapshot_from_entry(
                        key,
                        codex_gen,
                        &replica.routing.runtime,
                    ))
                    .context("encode mirrored Codex request snapshot")?,
                    cache.request_snapshot_ttl(PROVIDER_CODEX, &key.key_id),
                ));
            }
        }
        cache
            .set_json_many(&snapshots)
            .await
            .context("local dispatch Valkey request snapshot mirror")?;
        let runtime_lookup = crate::request_cache::CachedRuntimeConfigLookup {
            record: Some(replica.routing.runtime.clone()),
        };
        cache
            .set_json(&cache.runtime_config_key(), &runtime_lookup, cache.runtime_config_ttl())
            .await
            .context("local dispatch Valkey runtime mirror")?;
        let refresh_interval_seconds = replica
            .routing
            .runtime
            .kiro_status_refresh_max_interval_seconds
            .max(0) as u64;
        let kiro_inventory = CachedKiroInventory {
            generation: kiro_gen,
            targets: replica
                .routing
                .kiro_accounts
                .values()
                .map(|account| CachedKiroInventoryTarget {
                    name: account.account_name.clone(),
                    disabled: account.disabled,
                    refresh_interval_seconds,
                    last_success_at: account
                        .cached_cache
                        .as_ref()
                        .and_then(|cache| cache.last_success_at),
                })
                .collect(),
        };
        cache
            .set_json(
                &cache.dispatch_inventory_key(PROVIDER_KIRO),
                &kiro_inventory,
                cache.dispatch_inventory_ttl(),
            )
            .await
            .context("local dispatch Valkey Kiro inventory mirror")?;
        let codex_inventory = CachedCodexInventory {
            generation: codex_gen,
            targets: replica
                .routing
                .codex_accounts
                .values()
                .map(|account| CachedCodexInventoryTarget {
                    name: account.account_name.clone(),
                    status: account.status.clone(),
                    auto_reset_rate_limit_enabled: account.auto_reset_rate_limit_enabled,
                    auto_reset_rate_limit_threshold_percent: account
                        .auto_reset_rate_limit_threshold_percent,
                })
                .collect(),
        };
        cache
            .set_json(
                &cache.dispatch_inventory_key(PROVIDER_CODEX),
                &codex_inventory,
                cache.dispatch_inventory_ttl(),
            )
            .await
            .context("local dispatch Valkey Codex inventory mirror")?;
        Ok(())
    }

    pub(super) async fn load_dispatch_token_delta_from_valkey(
        &self,
        since_ms: i64,
    ) -> anyhow::Result<Option<TokenPlane>> {
        let Some(cache) = self.request_cache.as_ref() else {
            return Ok(None);
        };
        let dirty = cache.list_token_dirty_since(since_ms).await?;
        if dirty.is_empty() {
            return Ok(Some(TokenPlane::default()));
        }
        let mut kiro_names = Vec::new();
        let mut codex_names = Vec::new();
        for entry in dirty {
            if entry.provider == PROVIDER_KIRO {
                kiro_names.push(entry.account_name);
            } else if entry.provider == PROVIDER_CODEX {
                codex_names.push(entry.account_name);
            }
        }
        let plane = self
            .load_dispatch_token_delta_for_names(&kiro_names, &codex_names)
            .await?;
        seed_auth_from_plane(cache, PROVIDER_KIRO, &plane.kiro_auth).await;
        seed_auth_from_plane(cache, PROVIDER_CODEX, &plane.codex_auth).await;
        Ok(Some(plane))
    }

    pub(crate) async fn load_valkey_kiro_inventory(&self) -> Option<Vec<KiroStatusRefreshTarget>> {
        let cache = self.request_cache.as_ref()?;
        match cache
            .get_json::<CachedKiroInventory>(&cache.dispatch_inventory_key(PROVIDER_KIRO))
            .await
        {
            Ok(Some(inventory)) => {
                // Read the generation after the payload so a concurrent
                // invalidation cannot make an older inventory look current.
                let generation = self
                    .current_dispatch_generation_checked(PROVIDER_KIRO)
                    .await
                    .ok()?;
                (inventory.generation == generation).then(|| {
                    inventory
                        .targets
                        .into_iter()
                        .map(|target| KiroStatusRefreshTarget {
                            name: target.name,
                            disabled: target.disabled,
                            refresh_interval_seconds: target.refresh_interval_seconds,
                            last_success_at: target.last_success_at,
                        })
                        .collect()
                })
            },
            _ => None,
        }
    }

    pub(crate) async fn load_valkey_codex_inventory(
        &self,
    ) -> Option<Vec<CodexStatusRefreshTarget>> {
        let cache = self.request_cache.as_ref()?;
        match cache
            .get_json::<CachedCodexInventory>(&cache.dispatch_inventory_key(PROVIDER_CODEX))
            .await
        {
            Ok(Some(inventory)) => {
                // Keep the validation read after the payload for the same
                // invalidate-versus-read ordering as request snapshots.
                let generation = self
                    .current_dispatch_generation_checked(PROVIDER_CODEX)
                    .await
                    .ok()?;
                (inventory.generation == generation).then(|| {
                    inventory
                        .targets
                        .into_iter()
                        .map(|target| CodexStatusRefreshTarget {
                            name: target.name,
                            status: target.status,
                            auto_reset_rate_limit_enabled: target.auto_reset_rate_limit_enabled,
                            auto_reset_rate_limit_threshold_percent: target
                                .auto_reset_rate_limit_threshold_percent,
                        })
                        .collect()
                })
            },
            _ => None,
        }
    }
}

async fn mirror_auth_tokens(
    cache: &RequestCache,
    provider: &str,
    tokens: &hashbrown::HashMap<String, TokenEntry>,
) -> anyhow::Result<()> {
    let mut batch = Vec::with_capacity(AUTH_MIRROR_BUILD_BATCH);
    for (name, token) in tokens {
        batch.push((
            cache.account_auth_key(provider, name),
            CachedAccountAuth {
                auth_json: token.auth_json.to_string(),
                updated_at_ms: token.updated_at_ms,
            },
            cache.account_auth_ttl(provider, name),
        ));
        if batch.len() == AUTH_MIRROR_BUILD_BATCH {
            cache
                .set_json_many(&batch)
                .await
                .with_context(|| format!("local dispatch Valkey {provider} auth mirror"))?;
            batch.clear();
        }
    }
    cache
        .set_json_many(&batch)
        .await
        .with_context(|| format!("local dispatch Valkey {provider} auth mirror"))
}

/// MGET account views and auth blobs for one provider. `hit` counts populated
/// views.
pub(super) async fn mget_account_pair<V: DeserializeOwned>(
    cache: &RequestCache,
    provider: &str,
    names: &[String],
    scope: &str,
) -> (u64, u64, Vec<Option<V>>, Vec<Option<CachedAccountAuth>>) {
    if names.is_empty() {
        return (0, 0, Vec::new(), Vec::new());
    }
    let view_keys = names
        .iter()
        .map(|name| cache.account_view_key(provider, name, scope))
        .collect::<Vec<_>>();
    let auth_keys = names
        .iter()
        .map(|name| cache.account_auth_key(provider, name))
        .collect::<Vec<_>>();
    let views = cache.mget_json::<V>(&view_keys).await.unwrap_or_default();
    let auths = cache
        .mget_json::<CachedAccountAuth>(&auth_keys)
        .await
        .unwrap_or_default();
    let tried = names.len() as u64;
    let hit = views.iter().filter(|view| view.is_some()).count() as u64;
    (tried, hit, views, auths)
}

async fn seed_auth_from_plane(
    cache: &RequestCache,
    provider: &str,
    tokens: &hashbrown::HashMap<String, crate::local_dispatch_cache::TokenEntry>,
) {
    if tokens.is_empty() {
        return;
    }
    let entries = tokens
        .iter()
        .map(|(name, token)| {
            (
                cache.account_auth_key(provider, name),
                CachedAccountAuth {
                    auth_json: token.auth_json.to_string(),
                    updated_at_ms: token.updated_at_ms,
                },
                cache.account_auth_ttl(provider, name),
            )
        })
        .collect::<Vec<_>>();
    if let Err(err) = cache.set_json_many(&entries).await {
        tracing::warn!(provider, error = %err, "token dirty miss fill SET failed");
    }
}
