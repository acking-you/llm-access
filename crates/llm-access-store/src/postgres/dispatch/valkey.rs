//! Shared Valkey plane for background catch-up and refresh inventory.
//!
//! Refresh lists and actor catch-up read this plane first. Postgres is only
//! used when the inventory keys are missing (cold shared cache).
//!
//! Token catch-up reads `{prefix}:dispatch:token-dirty` (one member per
//! account name, score = latest `updated_at_ms`) then MGET `acct:auth`.
//! Full-table Postgres auth scans are the no-Valkey fallback only.

use std::collections::HashMap;

use llm_access_core::store::{
    CodexStatusRefreshTarget, KiroStatusRefreshTarget, PROVIDER_CODEX, PROVIDER_KIRO,
};
use serde::de::DeserializeOwned;

use super::{
    super::PostgresControlRepository,
    convert::{
        access_token_from_auth_json, codex_entry_from_view, codex_snapshot_from_entry,
        codex_view_from_entry, key_entry_from_codex_snapshot, key_entry_from_kiro_snapshot,
        kiro_entry_from_view, kiro_snapshot_from_entry, kiro_view_from_entry,
        token_from_cached_auth,
    },
};
use crate::{
    local_dispatch_cache::{DispatchReplica, GroupEntry, TokenEntry, TokenPlane},
    request_cache::{
        CachedAccountAuth, CachedCodexAccountView, CachedCodexInventory,
        CachedCodexInventoryTarget, CachedCodexRequestSnapshot, CachedDispatchGroupEntry,
        CachedDispatchGroupInventory, CachedDispatchKeyInventory, CachedDispatchKeyRef,
        CachedKiroAccountView, CachedKiroInventory, CachedKiroInventoryTarget,
        CachedKiroRequestSnapshot, CachedRuntimeConfigLookup, RequestCache,
    },
};

impl PostgresControlRepository {
    pub(super) async fn mirror_dispatch_replica(&self, replica: &DispatchReplica) {
        let Some(cache) = self.request_cache.as_ref() else {
            return;
        };
        let kiro_gen = self.current_dispatch_generation(PROVIDER_KIRO).await;
        let codex_gen = self.current_dispatch_generation(PROVIDER_CODEX).await;
        let scope = self.proxy_scope.cache_key_segment();
        let mut auths = Vec::new();
        let mut kiro_views = Vec::new();
        let mut codex_views = Vec::new();
        for (name, token) in &replica.tokens.kiro_auth {
            auths.push((
                cache.account_auth_key(PROVIDER_KIRO, name),
                CachedAccountAuth {
                    auth_json: token.auth_json.clone(),
                    updated_at_ms: token.updated_at_ms,
                },
                cache.account_auth_ttl(PROVIDER_KIRO, name),
            ));
        }
        for (name, token) in &replica.tokens.codex_auth {
            auths.push((
                cache.account_auth_key(PROVIDER_CODEX, name),
                CachedAccountAuth {
                    auth_json: token.auth_json.clone(),
                    updated_at_ms: token.updated_at_ms,
                },
                cache.account_auth_ttl(PROVIDER_CODEX, name),
            ));
        }
        if let Err(err) = cache.set_json_many(&auths).await {
            tracing::warn!(error = %err, "local dispatch valkey auth mirror failed");
        }
        for account in replica.routing.kiro_accounts.values() {
            kiro_views.push((
                cache.account_view_key(PROVIDER_KIRO, &account.account_name, scope),
                kiro_view_from_entry(account, kiro_gen),
                cache.account_view_ttl(PROVIDER_KIRO, &account.account_name, scope),
            ));
        }
        if let Err(err) = cache.set_json_many(&kiro_views).await {
            tracing::warn!(error = %err, "local dispatch valkey kiro view mirror failed");
        }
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
        if let Err(err) = cache.set_json_many(&codex_views).await {
            tracing::warn!(error = %err, "local dispatch valkey codex view mirror failed");
        }
        let mut snapshots = Vec::new();
        for key in replica.routing.keys_by_id.values() {
            if key.provider_type == PROVIDER_KIRO {
                snapshots.push((
                    cache.request_snapshot_key(PROVIDER_KIRO, &key.key_id),
                    serde_json::to_value(kiro_snapshot_from_entry(key, kiro_gen))
                        .unwrap_or(serde_json::Value::Null),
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
                    .unwrap_or(serde_json::Value::Null),
                    cache.request_snapshot_ttl(PROVIDER_CODEX, &key.key_id),
                ));
            }
        }
        if let Err(err) = cache.set_json_many(&snapshots).await {
            tracing::warn!(error = %err, "local dispatch valkey snapshot mirror failed");
        }
        let runtime_lookup = crate::request_cache::CachedRuntimeConfigLookup {
            record: Some(replica.routing.runtime.clone()),
        };
        if let Err(err) = cache
            .set_json(&cache.runtime_config_key(), &runtime_lookup, cache.runtime_config_ttl())
            .await
        {
            tracing::warn!(error = %err, "local dispatch valkey runtime mirror failed");
        }
        let refresh_interval_seconds = replica
            .routing
            .runtime
            .kiro_status_refresh_max_interval_seconds
            .max(0) as u64;
        let kiro_inventory = CachedKiroInventory {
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
        if let Err(err) = cache
            .set_json(
                &cache.dispatch_inventory_key(PROVIDER_KIRO),
                &kiro_inventory,
                cache.dispatch_inventory_ttl(),
            )
            .await
        {
            tracing::warn!(error = %err, "local dispatch valkey kiro inventory mirror failed");
        }
        let codex_inventory = CachedCodexInventory {
            targets: replica
                .routing
                .codex_accounts
                .values()
                .map(|account| CachedCodexInventoryTarget {
                    name: account.account_name.clone(),
                    status: account.status.clone(),
                    auto_reset_rate_limit_enabled: false,
                    auto_reset_rate_limit_threshold_percent: 3,
                })
                .collect(),
        };
        if let Err(err) = cache
            .set_json(
                &cache.dispatch_inventory_key(PROVIDER_CODEX),
                &codex_inventory,
                cache.dispatch_inventory_ttl(),
            )
            .await
        {
            tracing::warn!(error = %err, "local dispatch valkey codex inventory mirror failed");
        }
        let keys = CachedDispatchKeyInventory {
            keys: replica
                .routing
                .keys_by_id
                .values()
                .map(|key| CachedDispatchKeyRef {
                    key_id: key.key_id.clone(),
                    key_hash: key.key_hash.clone(),
                    provider: key.provider_type.clone(),
                })
                .collect(),
        };
        if let Err(err) = cache
            .set_json(&cache.dispatch_inventory_key("keys"), &keys, cache.dispatch_inventory_ttl())
            .await
        {
            tracing::warn!(error = %err, "local dispatch valkey key inventory mirror failed");
        }
        let groups = CachedDispatchGroupInventory {
            groups: replica
                .routing
                .groups_by_id
                .iter()
                .map(|(id, group)| {
                    (id.clone(), CachedDispatchGroupEntry {
                        account_names: group.account_names.clone(),
                        updated_at_ms: group.updated_at_ms,
                    })
                })
                .collect(),
        };
        if let Err(err) = cache
            .set_json(
                &cache.dispatch_inventory_key("groups"),
                &groups,
                cache.dispatch_inventory_ttl(),
            )
            .await
        {
            tracing::warn!(error = %err, "local dispatch valkey group inventory mirror failed");
        }
    }

    pub(super) async fn load_dispatch_replica_from_valkey(
        &self,
    ) -> anyhow::Result<Option<DispatchReplica>> {
        let Some(cache) = self.request_cache.as_ref() else {
            return Ok(None);
        };
        let kiro_inventory = cache
            .get_json::<CachedKiroInventory>(&cache.dispatch_inventory_key(PROVIDER_KIRO))
            .await
            .ok()
            .flatten();
        let codex_inventory = cache
            .get_json::<CachedCodexInventory>(&cache.dispatch_inventory_key(PROVIDER_CODEX))
            .await
            .ok()
            .flatten();
        let key_inventory = cache
            .get_json::<CachedDispatchKeyInventory>(&cache.dispatch_inventory_key("keys"))
            .await
            .ok()
            .flatten();
        if kiro_inventory.is_none() && codex_inventory.is_none() && key_inventory.is_none() {
            return Ok(None);
        }
        let scope = self.proxy_scope.cache_key_segment();
        let mut replica = DispatchReplica::default();
        replica.routing.hydrated_at_ms = super::super::now_ms();
        if let Ok(Some(lookup)) = cache
            .get_json::<CachedRuntimeConfigLookup>(&cache.runtime_config_key())
            .await
        {
            if let Some(runtime) = lookup.record {
                replica.routing.runtime = runtime;
            }
        }
        if let Ok(Some(groups)) = cache
            .get_json::<CachedDispatchGroupInventory>(&cache.dispatch_inventory_key("groups"))
            .await
        {
            replica.routing.groups_by_id = groups
                .groups
                .into_iter()
                .map(|(id, group)| {
                    (id, GroupEntry {
                        account_names: group.account_names,
                        updated_at_ms: group.updated_at_ms,
                        apply_seq: 0,
                    })
                })
                .collect();
        }
        if let Some(inventory) = kiro_inventory {
            let names = inventory
                .targets
                .into_iter()
                .map(|target| target.name)
                .collect::<Vec<_>>();
            overlay_kiro_from_valkey(cache, &mut replica, &names, scope).await;
        }
        if let Some(inventory) = codex_inventory {
            let names = inventory
                .targets
                .into_iter()
                .map(|target| target.name)
                .collect::<Vec<_>>();
            overlay_codex_from_valkey(cache, &mut replica, &names, scope).await;
        }
        if let Some(inventory) = key_inventory {
            overlay_keys_from_valkey(cache, &mut replica, inventory.keys).await;
        }
        if replica.routing.keys_by_id.is_empty()
            && replica.routing.kiro_accounts.is_empty()
            && replica.routing.codex_accounts.is_empty()
        {
            return Ok(None);
        }
        Ok(Some(replica))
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
        let mut kiro_scores = HashMap::new();
        let mut codex_scores = HashMap::new();
        for entry in dirty {
            if entry.provider == PROVIDER_KIRO {
                kiro_scores.insert(entry.account_name.clone(), entry.updated_at_ms);
                kiro_names.push(entry.account_name);
            } else if entry.provider == PROVIDER_CODEX {
                codex_scores.insert(entry.account_name.clone(), entry.updated_at_ms);
                codex_names.push(entry.account_name);
            }
        }
        let mut plane = TokenPlane::default();
        overlay_auth_tokens(cache, PROVIDER_KIRO, &kiro_names, &kiro_scores, &mut plane.kiro_auth)
            .await?;
        overlay_auth_tokens(
            cache,
            PROVIDER_CODEX,
            &codex_names,
            &codex_scores,
            &mut plane.codex_auth,
        )
        .await?;
        let missing_kiro = missing_names(&kiro_names, &plane.kiro_auth);
        let missing_codex = missing_names(&codex_names, &plane.codex_auth);
        if !missing_kiro.is_empty() || !missing_codex.is_empty() {
            let filled = self
                .load_dispatch_token_delta_for_names(&missing_kiro, &missing_codex)
                .await?;
            seed_auth_from_plane(cache, PROVIDER_KIRO, &filled.kiro_auth).await;
            seed_auth_from_plane(cache, PROVIDER_CODEX, &filled.codex_auth).await;
            plane.kiro_auth.extend(filled.kiro_auth);
            plane.codex_auth.extend(filled.codex_auth);
            for name in missing_names(&missing_kiro, &plane.kiro_auth) {
                let _ = cache.remove_token_dirty(PROVIDER_KIRO, &name).await;
            }
            for name in missing_names(&missing_codex, &plane.codex_auth) {
                let _ = cache.remove_token_dirty(PROVIDER_CODEX, &name).await;
            }
        }
        Ok(Some(plane))
    }

    pub(super) async fn load_dispatch_token_plane_from_valkey(
        &self,
    ) -> anyhow::Result<Option<TokenPlane>> {
        let Some(replica) = self.load_dispatch_replica_from_valkey().await? else {
            return Ok(None);
        };
        if replica.tokens.kiro_auth.is_empty() && replica.tokens.codex_auth.is_empty() {
            return Ok(None);
        }
        Ok(Some(replica.tokens))
    }

    pub(crate) async fn load_valkey_kiro_inventory(&self) -> Option<Vec<KiroStatusRefreshTarget>> {
        let cache = self.request_cache.as_ref()?;
        match cache
            .get_json::<CachedKiroInventory>(&cache.dispatch_inventory_key(PROVIDER_KIRO))
            .await
        {
            Ok(Some(inventory)) => Some(
                inventory
                    .targets
                    .into_iter()
                    .map(|target| KiroStatusRefreshTarget {
                        name: target.name,
                        disabled: target.disabled,
                        refresh_interval_seconds: target.refresh_interval_seconds,
                        last_success_at: target.last_success_at,
                    })
                    .collect(),
            ),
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
            Ok(Some(inventory)) => Some(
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
                    .collect(),
            ),
            _ => None,
        }
    }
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

async fn overlay_kiro_from_valkey(
    cache: &RequestCache,
    replica: &mut DispatchReplica,
    names: &[String],
    scope: &str,
) {
    let (_, _, views, auths) =
        mget_account_pair::<CachedKiroAccountView>(cache, PROVIDER_KIRO, names, scope).await;
    for (index, name) in names.iter().enumerate() {
        if let Some(view) = views.get(index).and_then(Option::as_ref).cloned() {
            replica
                .routing
                .kiro_accounts
                .insert(name.clone(), kiro_entry_from_view(view));
        }
        if let Some(auth) = auths.get(index).and_then(Option::as_ref) {
            replica
                .tokens
                .kiro_auth
                .insert(name.clone(), token_from_cached_auth(auth, 0));
        }
    }
}

async fn overlay_codex_from_valkey(
    cache: &RequestCache,
    replica: &mut DispatchReplica,
    names: &[String],
    scope: &str,
) {
    let (_, _, views, auths) =
        mget_account_pair::<CachedCodexAccountView>(cache, PROVIDER_CODEX, names, scope).await;
    for (index, name) in names.iter().enumerate() {
        if let Some(view) = views.get(index).and_then(Option::as_ref).cloned() {
            replica
                .routing
                .codex_accounts
                .insert(name.clone(), codex_entry_from_view(view));
        }
        if let Some(auth) = auths.get(index).and_then(Option::as_ref) {
            replica
                .tokens
                .codex_auth
                .insert(name.clone(), token_from_cached_auth(auth, 0));
        }
    }
}

fn missing_names(names: &[String], present: &HashMap<String, TokenEntry>) -> Vec<String> {
    names
        .iter()
        .filter(|name| !present.contains_key(*name))
        .cloned()
        .collect()
}

async fn overlay_auth_tokens(
    cache: &RequestCache,
    provider: &str,
    names: &[String],
    scores: &HashMap<String, i64>,
    dest: &mut HashMap<String, TokenEntry>,
) -> anyhow::Result<()> {
    if names.is_empty() {
        return Ok(());
    }
    let keys = names
        .iter()
        .map(|name| cache.account_auth_key(provider, name))
        .collect::<Vec<_>>();
    let auths = cache.mget_json::<CachedAccountAuth>(&keys).await?;
    for (index, name) in names.iter().enumerate() {
        let Some(auth) = auths.get(index).and_then(Option::as_ref) else {
            continue;
        };
        let updated_at_ms = if auth.updated_at_ms > 0 {
            auth.updated_at_ms
        } else {
            scores.get(name).copied().unwrap_or(0)
        };
        dest.insert(name.clone(), TokenEntry {
            auth_json: auth.auth_json.clone(),
            updated_at_ms,
            apply_seq: 0,
            last_access_ms: 0,
        });
    }
    Ok(())
}

async fn seed_auth_from_plane(
    cache: &RequestCache,
    provider: &str,
    tokens: &HashMap<String, TokenEntry>,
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
                    auth_json: token.auth_json.clone(),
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

async fn overlay_keys_from_valkey(
    cache: &RequestCache,
    replica: &mut DispatchReplica,
    keys: Vec<CachedDispatchKeyRef>,
) {
    for key_ref in keys {
        if key_ref.provider == PROVIDER_KIRO {
            let snapshot_key = cache.request_snapshot_key(PROVIDER_KIRO, &key_ref.key_id);
            if let Ok(Some(snapshot)) = cache
                .get_json::<CachedKiroRequestSnapshot>(&snapshot_key)
                .await
            {
                let entry = key_entry_from_kiro_snapshot(snapshot, &key_ref.key_hash);
                replica
                    .routing
                    .keys_by_hash
                    .insert(entry.key_hash.clone(), entry.key_id.clone());
                replica
                    .routing
                    .keys_by_id
                    .insert(entry.key_id.clone(), entry);
            }
        } else if key_ref.provider == PROVIDER_CODEX {
            let snapshot_key = cache.request_snapshot_key(PROVIDER_CODEX, &key_ref.key_id);
            if let Ok(Some(snapshot)) = cache
                .get_json::<CachedCodexRequestSnapshot>(&snapshot_key)
                .await
            {
                let entry = key_entry_from_codex_snapshot(snapshot, &key_ref.key_hash);
                replica
                    .routing
                    .keys_by_hash
                    .insert(entry.key_hash.clone(), entry.key_id.clone());
                replica
                    .routing
                    .keys_by_id
                    .insert(entry.key_id.clone(), entry);
            }
        }
    }
}
