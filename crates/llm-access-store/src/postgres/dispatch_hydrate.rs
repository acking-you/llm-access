//! Uncached Postgres snapshot used by the local-dispatch background actor.

use std::sync::{Arc, Weak};

use anyhow::Context;
use async_trait::async_trait;
use llm_access_core::store::{
    self as core_store, CodexStatusRefreshTarget, DispatchLayerSample, KiroStatusRefreshTarget,
    PROVIDER_CODEX, PROVIDER_KIRO,
};

use super::{
    cache_convert::{
        build_cached_kiro_account_view, cached_codex_account_view_from_row,
        cached_proxy_from_option, proxy_from_cached_option,
    },
    json::{decode_optional_json, non_negative_i64_to_u64},
    PostgresControlRepository,
};
use crate::{
    local_dispatch_cache::{
        AccountAuthRow, AnthropicChannelEntry, CodexRoutingEntry, DispatchFillTrace,
        DispatchReplica, DispatchSource, GroupEntry, KeyDispatchEntry, KeyRoutePolicy,
        KiroRoutingEntry, LocalDispatchCache, TokenEntry, TokenPlane,
    },
    records::{KeyBundle, KeyRouteConfig, RuntimeConfigRecord},
    request_cache::{
        CachedAccountAuth, CachedAuthLookup, CachedAuthenticatedKey, CachedCodexAccountView,
        CachedCodexInventory, CachedCodexInventoryTarget, CachedCodexRequestSnapshot,
        CachedDispatchGroupEntry, CachedDispatchGroupInventory, CachedDispatchKeyInventory,
        CachedDispatchKeyRef, CachedKiroAccountView, CachedKiroInventory,
        CachedKiroInventoryTarget, CachedKiroRequestSnapshot, CachedRuntimeConfigLookup,
    },
};

/// Weak handle so the hydrate actor does not create an Arc cycle.
pub struct PostgresDispatchSource {
    repo: Weak<PostgresControlRepository>,
}

impl PostgresDispatchSource {
    /// Build a source from the live repository after it is wrapped in `Arc`.
    pub fn from_repo(repo: &Arc<PostgresControlRepository>) -> Self {
        Self {
            repo: Arc::downgrade(repo),
        }
    }
}

#[async_trait]
impl DispatchSource for PostgresDispatchSource {
    async fn load_replica(&self) -> anyhow::Result<DispatchReplica> {
        let repo = self
            .repo
            .upgrade()
            .context("postgres control repository dropped during dispatch hydrate")?;
        repo.load_dispatch_replica_uncached().await
    }

    async fn current_generations(&self) -> anyhow::Result<(i64, i64)> {
        let Some(repo) = self.repo.upgrade() else {
            return Ok((0, 0));
        };
        Ok((
            repo.current_dispatch_generation(PROVIDER_KIRO).await,
            repo.current_dispatch_generation(PROVIDER_CODEX).await,
        ))
    }

    async fn load_shared_replica(&self) -> anyhow::Result<Option<DispatchReplica>> {
        let Some(repo) = self.repo.upgrade() else {
            return Ok(None);
        };
        repo.load_dispatch_replica_from_valkey().await
    }

    async fn load_shared_token_plane(&self) -> anyhow::Result<Option<TokenPlane>> {
        let Some(repo) = self.repo.upgrade() else {
            return Ok(None);
        };
        repo.load_dispatch_token_plane_from_valkey().await
    }

    async fn load_account_auth(
        &self,
        provider: &str,
        account: &str,
    ) -> anyhow::Result<Option<AccountAuthRow>> {
        let repo = self
            .repo
            .upgrade()
            .context("postgres control repository dropped during auth reload")?;
        repo.load_dispatch_account_auth(provider, account).await
    }

    async fn load_token_delta(&self, since_ms: i64) -> anyhow::Result<TokenPlane> {
        let repo = self
            .repo
            .upgrade()
            .context("postgres control repository dropped during token reconcile")?;
        repo.load_dispatch_token_delta(since_ms).await
    }

    async fn load_token_plane(&self) -> anyhow::Result<TokenPlane> {
        let repo = self
            .repo
            .upgrade()
            .context("postgres control repository dropped during token full scan")?;
        let mut replica = DispatchReplica::default();
        repo.load_auth_plane(&mut replica).await?;
        Ok(replica.tokens)
    }

    async fn mirror_replica(&self, replica: &DispatchReplica) -> anyhow::Result<()> {
        let Some(repo) = self.repo.upgrade() else {
            return Ok(());
        };
        repo.mirror_dispatch_replica(replica).await;
        Ok(())
    }
}

impl PostgresControlRepository {
    pub(super) async fn load_dispatch_replica_uncached(&self) -> anyhow::Result<DispatchReplica> {
        let started_at_ms = super::now_ms();
        let proxy_context = self
            .load_provider_proxy_resolution_context(PROVIDER_KIRO)
            .await?;
        let kiro_rows = self.list_kiro_route_candidate_rows().await?;
        let kiro_status = self.list_kiro_cached_status_parts_rows().await?;
        let mut replica = DispatchReplica::default();
        replica.routing.last_hydrate_started_at_ms = started_at_ms;
        replica.routing.hydrated_at_ms = super::now_ms();
        replica.routing.runtime = self.load_runtime_config_record().await?.unwrap_or_default();
        replica.routing.codex_rate_limit = self.load_codex_rate_limit_status_row().await?;
        replica.routing.groups_by_id = self.load_dispatch_groups().await?;
        replica.routing.anthropic_channels = self
            .load_dispatch_anthropic_channels(&proxy_context)
            .await?;
        for row in &kiro_rows {
            let status = kiro_status.get(&row.account_name).cloned();
            let view = build_cached_kiro_account_view(row, status, &proxy_context, 0)?;
            replica
                .routing
                .kiro_accounts
                .insert(view.account_name.clone(), kiro_entry_from_view(view));
        }
        let codex_proxy = self
            .load_provider_proxy_resolution_context(PROVIDER_CODEX)
            .await?;
        for row in self.list_codex_route_candidate_rows().await? {
            let view = cached_codex_account_view_from_row(&row, 0, &codex_proxy)?;
            replica
                .routing
                .codex_accounts
                .insert(view.account_name.clone(), codex_entry_from_view(view));
        }
        let kiro_names = replica
            .routing
            .kiro_accounts
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        let codex_names = replica
            .routing
            .codex_accounts
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        for bundle in self.list_key_bundles().await? {
            let defaults = if bundle.key.provider_type == PROVIDER_KIRO {
                kiro_names.clone()
            } else {
                codex_names.clone()
            };
            let selected = self
                .resolve_route_account_names(&bundle.key.provider_type, &bundle.route, defaults)
                .await
                .unwrap_or_default();
            let entry = key_entry_from_bundle(
                &bundle,
                selected,
                &replica.routing.runtime,
                &replica.routing.groups_by_id,
            );
            replica
                .routing
                .keys_by_hash
                .insert(entry.key_hash.clone(), entry.key_id.clone());
            replica
                .routing
                .keys_by_id
                .insert(entry.key_id.clone(), entry);
        }
        self.load_auth_plane(&mut replica).await?;
        stamp_account_clocks_from_tokens(&mut replica);
        Ok(replica)
    }

    pub(super) async fn load_dispatch_token_delta(
        &self,
        since_ms: i64,
    ) -> anyhow::Result<TokenPlane> {
        let mut plane = TokenPlane::default();
        let kiro_rows = self
            .client
            .query(
                "SELECT account_name, auth_json::text, updated_at_ms
                 FROM llm_kiro_accounts
                 WHERE updated_at_ms > $1",
                &[&since_ms],
            )
            .await
            .context("load kiro token delta")?;
        for row in kiro_rows {
            let name: String = row.get("account_name");
            plane.kiro_auth.insert(name, TokenEntry {
                auth_json: row
                    .get::<_, Option<String>>("auth_json")
                    .unwrap_or_default(),
                updated_at_ms: row.get("updated_at_ms"),
                apply_seq: 0,
                last_access_ms: 0,
            });
        }
        let codex_rows = self
            .client
            .query(
                "SELECT account_name, auth_json::text, updated_at_ms
                 FROM llm_codex_accounts
                 WHERE updated_at_ms > $1",
                &[&since_ms],
            )
            .await
            .context("load codex token delta")?;
        for row in codex_rows {
            let name: String = row.get("account_name");
            plane.codex_auth.insert(name, TokenEntry {
                auth_json: row
                    .get::<_, Option<String>>("auth_json")
                    .unwrap_or_default(),
                updated_at_ms: row.get("updated_at_ms"),
                apply_seq: 0,
                last_access_ms: 0,
            });
        }
        Ok(plane)
    }

    async fn load_dispatch_groups(
        &self,
    ) -> anyhow::Result<std::collections::HashMap<String, GroupEntry>> {
        let mut groups = std::collections::HashMap::new();
        for provider in [PROVIDER_KIRO, PROVIDER_CODEX] {
            for group in self.list_admin_account_groups_rows(provider).await? {
                groups.insert(group.id, GroupEntry {
                    account_names: group.account_names,
                    updated_at_ms: group.updated_at,
                    apply_seq: 0,
                });
            }
        }
        Ok(groups)
    }

    async fn load_dispatch_anthropic_channels(
        &self,
        proxy_context: &super::ProviderProxyResolutionContext,
    ) -> anyhow::Result<std::collections::HashMap<String, AnthropicChannelEntry>> {
        let mut channels = std::collections::HashMap::new();
        for row in self.list_anthropic_upstream_channel_rows(false).await? {
            let proxy = super::proxy_support::resolve_provider_proxy_config_from_context(
                &row.proxy_mode,
                row.proxy_config_id.as_deref(),
                proxy_context,
            )
            .ok()
            .flatten();
            channels.insert(row.channel_name.clone(), AnthropicChannelEntry {
                channel_name: row.channel_name,
                status: row.status,
                base_url: row.base_url,
                api_key: row.api_key,
                weight: row.weight,
                max_concurrency: row.max_concurrency,
                rpm_limit: row.rpm_limit,
                min_start_interval_ms: row.min_start_interval_ms,
                cache_hit_rate_limits: row.cache_hit_rate_limits,
                proxy,
                updated_at_ms: row.updated_at_ms,
                apply_seq: 0,
            });
        }
        Ok(channels)
    }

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
                },
                cache.account_auth_ttl(PROVIDER_KIRO, name),
            ));
        }
        for (name, token) in &replica.tokens.codex_auth {
            auths.push((
                cache.account_auth_key(PROVIDER_CODEX, name),
                CachedAccountAuth {
                    auth_json: token.auth_json.clone(),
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
        replica.routing.hydrated_at_ms = super::now_ms();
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

    pub(super) async fn load_valkey_kiro_inventory(&self) -> Option<Vec<KiroStatusRefreshTarget>> {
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

    pub(super) async fn load_valkey_codex_inventory(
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

    pub(super) async fn load_dispatch_account_auth(
        &self,
        provider: &str,
        account: &str,
    ) -> anyhow::Result<Option<AccountAuthRow>> {
        let sql = if provider == PROVIDER_KIRO {
            "SELECT account_name, auth_json::text, updated_at_ms, status, last_error,
                    last_refresh_at_ms, profile_arn, user_id, CAST(NULL AS text) AS account_id
             FROM llm_kiro_accounts WHERE account_name = $1"
        } else {
            "SELECT account_name, auth_json::text, updated_at_ms, status, last_error,
                    last_refresh_at_ms, CAST(NULL AS text) AS profile_arn,
                    CAST(NULL AS text) AS user_id, account_id
             FROM llm_codex_accounts WHERE account_name = $1"
        };
        let account_name = account.to_string();
        let row = self.client.query_opt(sql, &[&account_name]).await?;
        let Some(row) = row else {
            return Ok(None);
        };
        Ok(Some(AccountAuthRow {
            provider: provider.to_string(),
            account_name: row.get("account_name"),
            auth_json: row
                .get::<_, Option<String>>("auth_json")
                .unwrap_or_default(),
            updated_at_ms: row.get("updated_at_ms"),
            status: row.get("status"),
            last_error: row.get("last_error"),
            last_refresh_at_ms: row.get("last_refresh_at_ms"),
            profile_arn: row.get("profile_arn"),
            user_id: row.get("user_id"),
            account_id: row.get("account_id"),
        }))
    }

    async fn load_auth_plane(&self, replica: &mut DispatchReplica) -> anyhow::Result<()> {
        let kiro_rows = self
            .client
            .query("SELECT account_name, auth_json::text, updated_at_ms FROM llm_kiro_accounts", &[
            ])
            .await
            .context("load kiro auth plane")?;
        for row in kiro_rows {
            let name: String = row.get("account_name");
            replica.tokens.kiro_auth.insert(name, TokenEntry {
                auth_json: row
                    .get::<_, Option<String>>("auth_json")
                    .unwrap_or_default(),
                updated_at_ms: row.get("updated_at_ms"),
                apply_seq: 0,
                last_access_ms: 0,
            });
        }
        let codex_rows = self
            .client
            .query(
                "SELECT account_name, auth_json::text, updated_at_ms FROM llm_codex_accounts",
                &[],
            )
            .await
            .context("load codex auth plane")?;
        for row in codex_rows {
            let name: String = row.get("account_name");
            replica.tokens.codex_auth.insert(name, TokenEntry {
                auth_json: row
                    .get::<_, Option<String>>("auth_json")
                    .unwrap_or_default(),
                updated_at_ms: row.get("updated_at_ms"),
                apply_seq: 0,
                last_access_ms: 0,
            });
        }
        Ok(())
    }
}

pub(super) fn kiro_entry_from_view(
    view: crate::request_cache::CachedKiroAccountView,
) -> KiroRoutingEntry {
    let status_refreshed_at_ms = view
        .cached_cache
        .as_ref()
        .and_then(|cache| cache.last_checked_at.or(cache.last_success_at))
        .unwrap_or(0);
    KiroRoutingEntry {
        account_name: view.account_name,
        profile_arn: view.profile_arn,
        user_id: view.user_id,
        status: view.status,
        request_max_concurrency: view.request_max_concurrency,
        request_rpm_limit: view.request_rpm_limit,
        request_min_start_interval_ms: view.request_min_start_interval_ms,
        last_error: view.last_error,
        disabled: view.disabled,
        minimum_remaining_credits_before_block: view.minimum_remaining_credits_before_block,
        manual_usage_limit: view.manual_usage_limit,
        pool_strategy: view.pool_strategy,
        api_region: view.api_region,
        proxy: proxy_from_cached_option(view.proxy),
        routing_identity: view.routing_identity,
        last_refresh_at_ms: None,
        account_updated_at_ms: 0,
        account_apply_seq: 0,
        cached_balance: view.cached_balance,
        cached_cache: view.cached_cache,
        status_refreshed_at_ms,
        status_apply_seq: 0,
        last_access_ms: 0,
    }
}

pub(super) fn codex_entry_from_view(
    view: crate::request_cache::CachedCodexAccountView,
) -> CodexRoutingEntry {
    CodexRoutingEntry {
        account_name: view.account_name,
        installation_id: view.installation_id,
        account_id: view.account_id,
        status: view.status,
        map_gpt53_codex_to_spark: view.map_gpt53_codex_to_spark,
        auth_refresh_enabled: view.auth_refresh_enabled,
        route_weight_tier: view.route_weight_tier,
        request_max_concurrency: view.request_max_concurrency,
        request_min_start_interval_ms: view.request_min_start_interval_ms,
        request_rpm_limit: view.request_rpm_limit,
        codex_image_generation_enabled: view.codex_image_generation_enabled,
        codex_image_generation_max_concurrency: view.codex_image_generation_max_concurrency,
        last_refresh_at_ms: view.last_refresh_at_ms,
        last_error: view.last_error,
        access_expires_at_ms: view
            .access_token
            .as_deref()
            .and_then(|token| core_store::codex_access_token_expires_at_ms(Some(token))),
        proxy: proxy_from_cached_option(view.proxy),
        account_updated_at_ms: 0,
        apply_seq: 0,
        last_access_ms: 0,
    }
}

pub(super) fn key_entry_from_bundle(
    bundle: &KeyBundle,
    selected: Vec<String>,
    runtime: &RuntimeConfigRecord,
    groups: &std::collections::HashMap<String, GroupEntry>,
) -> KeyDispatchEntry {
    let cache_policy_json = super::cache_convert::effective_kiro_cache_policy_json(
        &runtime.kiro_cache_policy_json,
        bundle.route.kiro_cache_policy_override_json.as_deref(),
    )
    .unwrap_or_else(|_| runtime.kiro_cache_policy_json.clone());
    let model_channel_preferences = core_store::normalize_kiro_model_channel_preferences(
        decode_optional_json(bundle.route.kiro_model_channel_preferences_json.as_deref())
            .unwrap_or_default(),
    );
    let mut policy = KeyRoutePolicy {
        moderation_enabled: bundle.route.moderation_enabled,
        request_validation_enabled: bundle.route.kiro_request_validation_enabled,
        cache_estimation_enabled: bundle.route.kiro_cache_estimation_enabled,
        zero_cache_debug_enabled: bundle.route.kiro_zero_cache_debug_enabled,
        full_request_logging_enabled: bundle.route.kiro_full_request_logging_enabled,
        policy_fallback_enabled: bundle.route.kiro_policy_fallback_enabled,
        policy_fallback_model: bundle.route.kiro_policy_fallback_model.clone(),
        remote_media_resolution_enabled: bundle.route.kiro_remote_media_resolution_enabled,
        latency_routing_enabled: bundle.route.kiro_latency_routing_enabled,
        thinking_guard_enabled: bundle.route.kiro_thinking_guard_enabled,
        model_name_map_json: bundle
            .route
            .model_name_map_json
            .clone()
            .unwrap_or_else(|| "{}".to_string()),
        model_group_preferred_account_names: model_group_prefs_from_route(
            &bundle.route,
            &selected,
            groups,
        ),
        cache_kmodels_json: runtime.kiro_cache_kmodels_json.clone(),
        cache_policy_json,
        billable_model_multipliers_json: bundle
            .route
            .kiro_billable_model_multipliers_override_json
            .clone()
            .unwrap_or_else(|| runtime.kiro_billable_model_multipliers_json.clone()),
        request_max_concurrency: bundle
            .route
            .request_max_concurrency
            .and_then(non_negative_i64_to_u64),
        request_min_start_interval_ms: bundle
            .route
            .request_min_start_interval_ms
            .and_then(non_negative_i64_to_u64),
        preferred_pool_strategy: bundle.route.preferred_pool_strategy.clone(),
        codex_fast_enabled: bundle.route.codex_fast_enabled,
        codex_strict_session_rejection_enabled: bundle.route.codex_strict_session_rejection_enabled,
        codex_image_generation_enabled: bundle.route.codex_image_generation_enabled,
        codex_image_direct_generation_enabled: bundle.route.codex_image_direct_generation_enabled,
        anthropic_upstream_pool_mode: bundle.route.kiro_anthropic_upstream_pool_mode.clone(),
        model_channel_preferences,
        ..KeyRoutePolicy::default()
    };
    crate::local_dispatch_cache::stamp_key_runtime_policy(&mut policy, runtime);
    KeyDispatchEntry {
        key_id: bundle.key.key_id.clone(),
        key_hash: bundle.key.key_hash.clone(),
        key_name: bundle.key.name.clone(),
        provider_type: bundle.key.provider_type.clone(),
        protocol_family: bundle.key.protocol_family.clone(),
        status: bundle.key.status.clone(),
        quota_billable_limit: bundle.key.quota_billable_limit,
        billable_tokens_used: bundle.rollup.billable_tokens,
        codex_responses_lite_enabled: bundle.route.codex_responses_lite_enabled,
        codex_full_request_logging_enabled: bundle.route.codex_full_request_logging_enabled,
        kiro_thinking_guard_enabled: bundle.route.kiro_thinking_guard_enabled,
        route_strategy: bundle
            .route
            .route_strategy
            .clone()
            .unwrap_or_else(|| "auto".to_string()),
        account_group_id: bundle.route.account_group_id.clone(),
        selected_account_names: selected,
        uses_default_account_pool: route_uses_default_pool(&bundle.route),
        key_updated_at_ms: bundle.key.updated_at_ms,
        apply_seq: 0,
        policy,
    }
}

fn key_entry_from_kiro_snapshot(
    snapshot: CachedKiroRequestSnapshot,
    key_hash: &str,
) -> KeyDispatchEntry {
    KeyDispatchEntry {
        key_id: snapshot.key.key_id,
        key_hash: key_hash.to_string(),
        key_name: snapshot.key.key_name,
        provider_type: snapshot.key.provider_type,
        protocol_family: snapshot.key.protocol_family,
        status: snapshot.key.status,
        quota_billable_limit: snapshot.key.quota_billable_limit,
        billable_tokens_used: snapshot.key.billable_tokens_used,
        codex_responses_lite_enabled: snapshot.key.codex_responses_lite_enabled,
        codex_full_request_logging_enabled: snapshot.key.codex_full_request_logging_enabled,
        kiro_thinking_guard_enabled: snapshot.key.kiro_thinking_guard_enabled,
        route_strategy: snapshot.route_strategy.clone(),
        account_group_id: snapshot.account_group_id_at_event.clone(),
        uses_default_account_pool: snapshot.account_group_id_at_event.is_none()
            && snapshot.route_strategy != "fixed",
        selected_account_names: snapshot.selected_account_names,
        key_updated_at_ms: 0,
        apply_seq: 0,
        policy: KeyRoutePolicy {
            upstream_headers_timeout_ms: snapshot.upstream_headers_timeout_ms,
            stream_idle_timeout_ms: snapshot.stream_idle_timeout_ms,
            moderation_enabled: snapshot.moderation_enabled,
            request_validation_enabled: snapshot.request_validation_enabled,
            cache_estimation_enabled: snapshot.cache_estimation_enabled,
            zero_cache_debug_enabled: snapshot.zero_cache_debug_enabled,
            full_request_logging_enabled: snapshot.full_request_logging_enabled,
            policy_fallback_enabled: snapshot.policy_fallback_enabled,
            policy_fallback_model: snapshot.policy_fallback_model,
            remote_media_resolution_enabled: snapshot.remote_media_resolution_enabled,
            latency_routing_enabled: snapshot.latency_routing_enabled,
            thinking_guard_enabled: snapshot.thinking_guard_enabled,
            model_name_map_json: snapshot.model_name_map_json,
            model_group_preferred_account_names: snapshot.model_group_preferred_account_names,
            cache_kmodels_json: snapshot.cache_kmodels_json,
            cache_policy_json: snapshot.cache_policy_json,
            context_usage_min_request_tokens: snapshot.context_usage_min_request_tokens,
            compact_trigger_tokens: snapshot.compact_trigger_tokens,
            prefix_cache_mode: snapshot.prefix_cache_mode,
            prefix_cache_max_tokens: snapshot.prefix_cache_max_tokens,
            prefix_cache_entry_ttl_seconds: snapshot.prefix_cache_entry_ttl_seconds,
            conversation_anchor_max_entries: snapshot.conversation_anchor_max_entries,
            conversation_anchor_ttl_seconds: snapshot.conversation_anchor_ttl_seconds,
            billable_model_multipliers_json: snapshot.billable_model_multipliers_json,
            request_max_concurrency: snapshot.request_max_concurrency,
            request_min_start_interval_ms: snapshot.request_min_start_interval_ms,
            preferred_pool_strategy: snapshot.preferred_pool_strategy,
            status_refresh_interval_seconds: snapshot.status_refresh_interval_seconds,
            anthropic_upstream_pool_mode: snapshot.anthropic_upstream_pool_mode,
            model_channel_preferences: snapshot.model_channel_preferences,
            ..KeyRoutePolicy::default()
        },
    }
}

fn key_entry_from_codex_snapshot(
    snapshot: CachedCodexRequestSnapshot,
    key_hash: &str,
) -> KeyDispatchEntry {
    KeyDispatchEntry {
        key_id: snapshot.key.key_id,
        key_hash: key_hash.to_string(),
        key_name: snapshot.key.key_name,
        provider_type: snapshot.key.provider_type,
        protocol_family: snapshot.key.protocol_family,
        status: snapshot.key.status,
        quota_billable_limit: snapshot.key.quota_billable_limit,
        billable_tokens_used: snapshot.key.billable_tokens_used,
        codex_responses_lite_enabled: snapshot.key.codex_responses_lite_enabled,
        codex_full_request_logging_enabled: snapshot.key.codex_full_request_logging_enabled,
        kiro_thinking_guard_enabled: snapshot.key.kiro_thinking_guard_enabled,
        route_strategy: snapshot.route_strategy.clone(),
        account_group_id: snapshot.account_group_id_at_event.clone(),
        uses_default_account_pool: snapshot.account_group_id_at_event.is_none()
            && snapshot.route_strategy != "fixed",
        selected_account_names: snapshot.selected_account_names,
        key_updated_at_ms: 0,
        apply_seq: 0,
        policy: KeyRoutePolicy {
            moderation_enabled: snapshot.moderation_enabled,
            request_max_concurrency: snapshot.request_max_concurrency,
            request_min_start_interval_ms: snapshot.request_min_start_interval_ms,
            codex_fast_enabled: snapshot.codex_fast_enabled,
            codex_strict_session_rejection_enabled: snapshot.codex_strict_session_rejection_enabled,
            codex_image_generation_enabled: snapshot.codex_image_generation_enabled,
            codex_image_direct_generation_enabled: snapshot.codex_image_direct_generation_enabled,
            ..KeyRoutePolicy::default()
        },
    }
}

pub(super) fn route_uses_default_pool(route: &KeyRouteConfig) -> bool {
    route.route_strategy.as_deref().unwrap_or("auto") != "fixed"
        && route
            .account_group_id
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .is_none()
        && decode_optional_json::<Vec<String>>(route.auto_account_names_json.as_deref())
            .map(|names| names.is_empty())
            .unwrap_or(true)
}

fn model_group_prefs_from_route(
    route: &KeyRouteConfig,
    selected: &[String],
    groups: &std::collections::HashMap<String, GroupEntry>,
) -> std::collections::BTreeMap<String, Vec<String>> {
    let raw = decode_optional_json::<std::collections::BTreeMap<String, String>>(
        route.kiro_model_group_preferences_json.as_deref(),
    )
    .unwrap_or_default();
    let preferences = core_store::normalize_kiro_model_group_preferences(raw);
    let selected = selected
        .iter()
        .cloned()
        .collect::<std::collections::BTreeSet<_>>();
    let mut resolved = std::collections::BTreeMap::new();
    for (model, group_id) in preferences {
        let Some(group) = groups.get(&group_id) else {
            continue;
        };
        let names = group
            .account_names
            .iter()
            .filter(|name| selected.contains(*name))
            .cloned()
            .collect::<Vec<_>>();
        resolved.insert(model, names);
    }
    resolved
}

fn stamp_account_clocks_from_tokens(replica: &mut DispatchReplica) {
    for (name, token) in &replica.tokens.kiro_auth {
        if let Some(account) = replica.routing.kiro_accounts.get_mut(name) {
            account.account_updated_at_ms = token.updated_at_ms;
        }
    }
    for (name, token) in &replica.tokens.codex_auth {
        if let Some(account) = replica.routing.codex_accounts.get_mut(name) {
            account.account_updated_at_ms = token.updated_at_ms;
        }
    }
}

fn access_token_from_auth_json(auth_json: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(auth_json).ok()?;
    value
        .get("access_token")
        .and_then(serde_json::Value::as_str)
        .or_else(|| value.get("accessToken").and_then(serde_json::Value::as_str))
        .or_else(|| {
            value.get("tokens").and_then(|tokens| {
                tokens
                    .get("access_token")
                    .and_then(serde_json::Value::as_str)
            })
        })
        .or_else(|| {
            value.get("tokens").and_then(|tokens| {
                tokens
                    .get("accessToken")
                    .and_then(serde_json::Value::as_str)
            })
        })
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
}

fn authenticated_key_from_entry(key: &KeyDispatchEntry) -> CachedAuthenticatedKey {
    CachedAuthenticatedKey {
        key_id: key.key_id.clone(),
        key_name: key.key_name.clone(),
        provider_type: key.provider_type.clone(),
        protocol_family: key.protocol_family.clone(),
        status: key.status.clone(),
        quota_billable_limit: key.quota_billable_limit,
        billable_tokens_used: key.billable_tokens_used,
        codex_responses_lite_enabled: key.codex_responses_lite_enabled,
        codex_full_request_logging_enabled: key.codex_full_request_logging_enabled,
        kiro_thinking_guard_enabled: key.kiro_thinking_guard_enabled,
    }
}

fn kiro_view_from_entry(account: &KiroRoutingEntry, generation: i64) -> CachedKiroAccountView {
    CachedKiroAccountView {
        generation,
        account_name: account.account_name.clone(),
        profile_arn: account.profile_arn.clone(),
        user_id: account.user_id.clone(),
        status: account.status.clone(),
        request_max_concurrency: account.request_max_concurrency,
        request_rpm_limit: account.request_rpm_limit,
        request_min_start_interval_ms: account.request_min_start_interval_ms,
        last_error: account.last_error.clone(),
        disabled: account.disabled,
        minimum_remaining_credits_before_block: account.minimum_remaining_credits_before_block,
        manual_usage_limit: account.manual_usage_limit,
        pool_strategy: account.pool_strategy.clone(),
        api_region: account.api_region.clone(),
        proxy: cached_proxy_from_option(account.proxy.clone()),
        routing_identity: account.routing_identity.clone(),
        cached_balance: account.cached_balance.clone(),
        cached_cache: account.cached_cache.clone(),
    }
}

fn codex_view_from_entry(
    account: &CodexRoutingEntry,
    generation: i64,
    access_token: Option<String>,
) -> CachedCodexAccountView {
    CachedCodexAccountView {
        generation,
        account_name: account.account_name.clone(),
        installation_id: account.installation_id.clone(),
        account_id: account.account_id.clone(),
        status: account.status.clone(),
        map_gpt53_codex_to_spark: account.map_gpt53_codex_to_spark,
        auth_refresh_enabled: account.auth_refresh_enabled,
        route_weight_tier: account.route_weight_tier.clone(),
        request_max_concurrency: account.request_max_concurrency,
        request_min_start_interval_ms: account.request_min_start_interval_ms,
        request_rpm_limit: account.request_rpm_limit,
        codex_image_generation_enabled: account.codex_image_generation_enabled,
        codex_image_generation_max_concurrency: account.codex_image_generation_max_concurrency,
        last_refresh_at_ms: account.last_refresh_at_ms,
        last_error: account.last_error.clone(),
        access_token,
        proxy: cached_proxy_from_option(account.proxy.clone()),
    }
}

fn kiro_snapshot_from_entry(key: &KeyDispatchEntry, generation: i64) -> CachedKiroRequestSnapshot {
    CachedKiroRequestSnapshot {
        key: authenticated_key_from_entry(key),
        generation,
        route_strategy: key.route_strategy.clone(),
        account_group_id_at_event: key.account_group_id.clone(),
        selected_account_names: key.selected_account_names.clone(),
        preferred_pool_strategy: key.policy.preferred_pool_strategy.clone(),
        anthropic_upstream_pool_mode: key.policy.anthropic_upstream_pool_mode.clone(),
        model_group_preferred_account_names: key.policy.model_group_preferred_account_names.clone(),
        model_channel_preferences: key.policy.model_channel_preferences.clone(),
        request_max_concurrency: key.policy.request_max_concurrency,
        request_min_start_interval_ms: key.policy.request_min_start_interval_ms,
        moderation_enabled: key.policy.moderation_enabled,
        request_validation_enabled: key.policy.request_validation_enabled,
        cache_estimation_enabled: key.policy.cache_estimation_enabled,
        zero_cache_debug_enabled: key.policy.zero_cache_debug_enabled,
        full_request_logging_enabled: key.policy.full_request_logging_enabled,
        policy_fallback_enabled: key.policy.policy_fallback_enabled,
        policy_fallback_model: key.policy.policy_fallback_model.clone(),
        remote_media_resolution_enabled: key.policy.remote_media_resolution_enabled,
        latency_routing_enabled: key.policy.latency_routing_enabled,
        thinking_guard_enabled: key.policy.thinking_guard_enabled,
        model_name_map_json: key.policy.model_name_map_json.clone(),
        cache_kmodels_json: key.policy.cache_kmodels_json.clone(),
        cache_policy_json: key.policy.cache_policy_json.clone(),
        context_usage_min_request_tokens: key.policy.context_usage_min_request_tokens,
        compact_trigger_tokens: key.policy.compact_trigger_tokens,
        upstream_headers_timeout_ms: key.policy.upstream_headers_timeout_ms,
        stream_idle_timeout_ms: key.policy.stream_idle_timeout_ms,
        prefix_cache_mode: key.policy.prefix_cache_mode.clone(),
        prefix_cache_max_tokens: key.policy.prefix_cache_max_tokens,
        prefix_cache_entry_ttl_seconds: key.policy.prefix_cache_entry_ttl_seconds,
        conversation_anchor_max_entries: key.policy.conversation_anchor_max_entries,
        conversation_anchor_ttl_seconds: key.policy.conversation_anchor_ttl_seconds,
        billable_model_multipliers_json: key.policy.billable_model_multipliers_json.clone(),
        status_refresh_interval_seconds: key.policy.status_refresh_interval_seconds,
    }
}

fn codex_snapshot_from_entry(
    key: &KeyDispatchEntry,
    generation: i64,
    runtime: &RuntimeConfigRecord,
) -> CachedCodexRequestSnapshot {
    CachedCodexRequestSnapshot {
        key: authenticated_key_from_entry(key),
        generation,
        route_strategy: key.route_strategy.clone(),
        account_group_id_at_event: key.account_group_id.clone(),
        selected_account_names: key.selected_account_names.clone(),
        request_max_concurrency: key.policy.request_max_concurrency,
        request_min_start_interval_ms: key.policy.request_min_start_interval_ms,
        moderation_enabled: key.policy.moderation_enabled,
        codex_fast_enabled: key.policy.codex_fast_enabled,
        codex_strict_session_rejection_enabled: key.policy.codex_strict_session_rejection_enabled,
        codex_image_generation_enabled: key.policy.codex_image_generation_enabled,
        codex_image_direct_generation_enabled: key.policy.codex_image_direct_generation_enabled,
        codex_weight_free: runtime.codex_weight_free,
        codex_weight_plus: runtime.codex_weight_plus,
        codex_weight_pro5x: runtime.codex_weight_pro5x,
        codex_weight_pro20x: runtime.codex_weight_pro20x,
    }
}

async fn overlay_kiro_from_valkey(
    cache: &crate::request_cache::RequestCache,
    replica: &mut DispatchReplica,
    names: &[String],
    scope: &str,
) {
    if names.is_empty() {
        return;
    }
    let view_keys = names
        .iter()
        .map(|name| cache.account_view_key(PROVIDER_KIRO, name, scope))
        .collect::<Vec<_>>();
    let auth_keys = names
        .iter()
        .map(|name| cache.account_auth_key(PROVIDER_KIRO, name))
        .collect::<Vec<_>>();
    let views = cache
        .mget_json::<CachedKiroAccountView>(&view_keys)
        .await
        .unwrap_or_default();
    let auths = cache
        .mget_json::<CachedAccountAuth>(&auth_keys)
        .await
        .unwrap_or_default();
    for (index, name) in names.iter().enumerate() {
        if let Some(view) = views.get(index).and_then(Option::as_ref).cloned() {
            replica
                .routing
                .kiro_accounts
                .insert(name.clone(), kiro_entry_from_view(view));
        }
        if let Some(auth) = auths.get(index).and_then(Option::as_ref) {
            replica.tokens.kiro_auth.insert(name.clone(), TokenEntry {
                auth_json: auth.auth_json.clone(),
                updated_at_ms: 0,
                apply_seq: 0,
                last_access_ms: 0,
            });
        }
    }
}

async fn overlay_codex_from_valkey(
    cache: &crate::request_cache::RequestCache,
    replica: &mut DispatchReplica,
    names: &[String],
    scope: &str,
) {
    if names.is_empty() {
        return;
    }
    let view_keys = names
        .iter()
        .map(|name| cache.account_view_key(PROVIDER_CODEX, name, scope))
        .collect::<Vec<_>>();
    let auth_keys = names
        .iter()
        .map(|name| cache.account_auth_key(PROVIDER_CODEX, name))
        .collect::<Vec<_>>();
    let views = cache
        .mget_json::<CachedCodexAccountView>(&view_keys)
        .await
        .unwrap_or_default();
    let auths = cache
        .mget_json::<CachedAccountAuth>(&auth_keys)
        .await
        .unwrap_or_default();
    for (index, name) in names.iter().enumerate() {
        if let Some(view) = views.get(index).and_then(Option::as_ref).cloned() {
            replica
                .routing
                .codex_accounts
                .insert(name.clone(), codex_entry_from_view(view));
        }
        if let Some(auth) = auths.get(index).and_then(Option::as_ref) {
            replica.tokens.codex_auth.insert(name.clone(), TokenEntry {
                auth_json: auth.auth_json.clone(),
                updated_at_ms: 0,
                apply_seq: 0,
                last_access_ms: 0,
            });
        }
    }
}

async fn overlay_keys_from_valkey(
    cache: &crate::request_cache::RequestCache,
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

impl PostgresControlRepository {
    pub(super) async fn lazy_fill_dispatch_key(
        &self,
        cache: &LocalDispatchCache,
        key_hash: &str,
    ) -> anyhow::Result<()> {
        let mut layers = vec![layer_sample("local_memory", false, 0, None, None, None)];
        let valkey_started = std::time::Instant::now();
        match self.try_fill_from_valkey(cache, key_hash).await {
            Ok(Some(sample)) => {
                cache.note_valkey_fill(sample.ms.max(0) as u64);
                layers.push(sample);
                if let Some(key) = cache.authenticate(key_hash) {
                    cache.record_fill_trace(&key.key_id, DispatchFillTrace {
                        layers,
                        terminal_layer: "valkey".to_string(),
                    });
                }
                return Ok(());
            },
            Ok(None) => {
                layers.push(layer_sample(
                    "valkey",
                    false,
                    elapsed_ms(valkey_started),
                    None,
                    None,
                    None,
                ));
            },
            Err(err) => {
                tracing::warn!(error = %err, "local dispatch valkey fill failed");
                layers.push(layer_sample(
                    "valkey",
                    false,
                    elapsed_ms(valkey_started),
                    None,
                    None,
                    None,
                ));
            },
        }
        let started = std::time::Instant::now();
        let Some(auth) = self.load_authenticated_key_by_hash(key_hash).await? else {
            return Ok(());
        };
        let Some((bundle, runtime, selected)) = self
            .load_snapshot_inputs(&auth.provider_type, &auth.key_id, None)
            .await?
        else {
            return Ok(());
        };
        let groups = cache.runtime_and_groups().1;
        let rows = selected.len() as u64;
        cache.apply_key_upsert(key_entry_from_bundle(&bundle, selected.clone(), &runtime, &groups));
        for name in &selected {
            if auth.provider_type == PROVIDER_KIRO {
                self.apply_local_kiro_account(name).await;
            } else if auth.provider_type == PROVIDER_CODEX {
                self.apply_local_codex_account(name).await;
            }
        }
        let ms = elapsed_ms(started);
        cache.note_postgres_fill(ms as u64);
        layers.push(layer_sample(
            "postgres",
            cache.authenticate(key_hash).is_some(),
            ms,
            None,
            None,
            Some(rows),
        ));
        if let Some(key) = cache.authenticate(key_hash) {
            cache.record_fill_trace(&key.key_id, DispatchFillTrace {
                layers,
                terminal_layer: "postgres".to_string(),
            });
        }
        Ok(())
    }

    async fn try_fill_from_valkey(
        &self,
        cache: &LocalDispatchCache,
        key_hash: &str,
    ) -> anyhow::Result<Option<DispatchLayerSample>> {
        let Some(request_cache) = self.request_cache.as_ref() else {
            return Ok(None);
        };
        let started = std::time::Instant::now();
        let Ok(Some(lookup)) = request_cache
            .get_json::<CachedAuthLookup>(&request_cache.auth_key(key_hash))
            .await
        else {
            return Ok(None);
        };
        let Some(auth) = lookup.key else {
            return Ok(None);
        };
        let provider = auth.provider_type.clone();
        let snapshot_key = request_cache.request_snapshot_key(&provider, &auth.key_id);
        let scope = self.proxy_scope.cache_key_segment();
        if provider == PROVIDER_KIRO {
            let Ok(Some(snapshot)) = request_cache
                .get_json::<CachedKiroRequestSnapshot>(&snapshot_key)
                .await
            else {
                return Ok(None);
            };
            let names = snapshot.selected_account_names.clone();
            let view_keys = names
                .iter()
                .map(|name| request_cache.account_view_key(PROVIDER_KIRO, name, scope))
                .collect::<Vec<_>>();
            let views = request_cache
                .mget_json::<CachedKiroAccountView>(&view_keys)
                .await
                .unwrap_or_default();
            let auth_keys = names
                .iter()
                .map(|name| request_cache.account_auth_key(PROVIDER_KIRO, name))
                .collect::<Vec<_>>();
            let auths = request_cache
                .mget_json::<CachedAccountAuth>(&auth_keys)
                .await
                .unwrap_or_default();
            let keys_tried = names.len() as u64;
            let keys_hit = views.iter().filter(|view| view.is_some()).count() as u64;
            if !names.is_empty() && keys_hit == 0 {
                return Ok(None);
            }
            let key_entry = key_entry_from_kiro_snapshot(snapshot, key_hash);
            let mut kiro = Vec::new();
            for (index, _name) in names.iter().enumerate() {
                let Some(view) = views.get(index).and_then(Option::as_ref).cloned() else {
                    continue;
                };
                let token = auths
                    .get(index)
                    .and_then(Option::as_ref)
                    .map(|auth| TokenEntry {
                        auth_json: auth.auth_json.clone(),
                        updated_at_ms: 0,
                        apply_seq: 0,
                        last_access_ms: crate::local_dispatch_cache::unix_ms(),
                    });
                kiro.push((kiro_entry_from_view(view), token));
            }
            cache.apply_lazy_slice(key_entry, kiro, Vec::new());
            return Ok(Some(layer_sample(
                "valkey",
                true,
                elapsed_ms(started),
                Some(keys_tried),
                Some(keys_hit),
                None,
            )));
        }
        if provider == PROVIDER_CODEX {
            let Ok(Some(snapshot)) = request_cache
                .get_json::<CachedCodexRequestSnapshot>(&snapshot_key)
                .await
            else {
                return Ok(None);
            };
            let names = snapshot.selected_account_names.clone();
            let view_keys = names
                .iter()
                .map(|name| request_cache.account_view_key(PROVIDER_CODEX, name, scope))
                .collect::<Vec<_>>();
            let views = request_cache
                .mget_json::<CachedCodexAccountView>(&view_keys)
                .await
                .unwrap_or_default();
            let auth_keys = names
                .iter()
                .map(|name| request_cache.account_auth_key(PROVIDER_CODEX, name))
                .collect::<Vec<_>>();
            let auths = request_cache
                .mget_json::<CachedAccountAuth>(&auth_keys)
                .await
                .unwrap_or_default();
            let keys_tried = names.len() as u64;
            let keys_hit = views.iter().filter(|view| view.is_some()).count() as u64;
            if !names.is_empty() && keys_hit == 0 {
                return Ok(None);
            }
            let key_entry = key_entry_from_codex_snapshot(snapshot, key_hash);
            let mut codex = Vec::new();
            for (index, _name) in names.iter().enumerate() {
                let Some(view) = views.get(index).and_then(Option::as_ref).cloned() else {
                    continue;
                };
                let token = auths
                    .get(index)
                    .and_then(Option::as_ref)
                    .map(|auth| TokenEntry {
                        auth_json: auth.auth_json.clone(),
                        updated_at_ms: 0,
                        apply_seq: 0,
                        last_access_ms: crate::local_dispatch_cache::unix_ms(),
                    });
                codex.push((codex_entry_from_view(view), token));
            }
            cache.apply_lazy_slice(key_entry, Vec::new(), codex);
            return Ok(Some(layer_sample(
                "valkey",
                true,
                elapsed_ms(started),
                Some(keys_tried),
                Some(keys_hit),
                None,
            )));
        }
        Ok(None)
    }
}

fn elapsed_ms(started: std::time::Instant) -> i64 {
    started.elapsed().as_millis().min(i64::MAX as u128) as i64
}

fn layer_sample(
    layer: &str,
    hit: bool,
    ms: i64,
    keys_tried: Option<u64>,
    keys_hit: Option<u64>,
    rows: Option<u64>,
) -> DispatchLayerSample {
    DispatchLayerSample {
        layer: layer.to_string(),
        hit,
        ms,
        keys_tried,
        keys_hit,
        rows,
    }
}
