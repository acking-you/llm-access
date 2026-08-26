//! Authoritative Postgres loads for full routing/auth snapshots and the
//! no-Valkey incremental-token fallback.

use anyhow::Context;
use llm_access_core::store::{PROVIDER_CODEX, PROVIDER_KIRO};

use super::{
    super::{
        cache_convert::{build_cached_kiro_account_view, cached_codex_account_view_from_row},
        PostgresControlRepository,
    },
    convert::{
        codex_entry_from_view, key_entry_from_bundle, kiro_entry_from_view,
        stamp_account_clocks_from_tokens,
    },
};
use crate::local_dispatch_cache::{
    AccountAuthRow, AnthropicChannelEntry, DispatchReplica, GroupEntry, TokenEntry, TokenPlane,
};

impl PostgresControlRepository {
    pub(super) async fn load_dispatch_replica_uncached(&self) -> anyhow::Result<DispatchReplica> {
        let started_at_ms = super::super::now_ms();
        let proxy_context = self
            .load_provider_proxy_resolution_context(PROVIDER_KIRO)
            .await?;
        // Disabled rows remain queryable in the control plane, but never enter
        // the request-path replica. Filtering before view conversion also
        // prevents an irrelevant broken proxy from becoming a routing error.
        let kiro_rows = self
            .list_kiro_route_candidate_rows()
            .await?
            .into_iter()
            .filter(|row| row.status == llm_access_core::store::KEY_STATUS_ACTIVE && !row.disabled)
            .collect::<Vec<_>>();
        let kiro_status = self.list_kiro_cached_status_parts_rows().await?;
        let mut replica = DispatchReplica::default();
        replica.routing.last_hydrate_started_at_ms = started_at_ms;
        replica.routing.hydrated_at_ms = super::super::now_ms();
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
        for row in self
            .list_codex_route_candidate_rows()
            .await?
            .into_iter()
            .filter(|row| row.status == llm_access_core::store::KEY_STATUS_ACTIVE)
        {
            let view = cached_codex_account_view_from_row(&row, 0, &codex_proxy)?;
            replica
                .routing
                .codex_accounts
                .insert(view.account_name.clone(), codex_entry_from_view(view));
        }
        let mut kiro_names = replica
            .routing
            .kiro_accounts
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        let mut codex_names = replica
            .routing
            .codex_accounts
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        kiro_names.sort_unstable();
        codex_names.sort_unstable();
        for bundle in self.list_key_bundles().await? {
            let defaults = if bundle.key.provider_type == PROVIDER_KIRO {
                kiro_names.clone()
            } else {
                codex_names.clone()
            };
            let mut selected = self
                .resolve_route_account_names(&bundle.key.provider_type, &bundle.route, defaults)
                .await
                .with_context(|| {
                    format!("resolve dispatch accounts for key {}", bundle.key.key_id)
                })?;
            selected.retain(|name| {
                if bundle.key.provider_type == PROVIDER_KIRO {
                    replica.routing.kiro_accounts.contains_key(name)
                } else {
                    replica.routing.codex_accounts.contains_key(name)
                }
            });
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

    /// Incremental path used only when Valkey is not configured. Prefer
    /// `load_dispatch_token_delta_from_valkey`.
    pub(super) async fn load_dispatch_token_delta(
        &self,
        since_ms: i64,
    ) -> anyhow::Result<TokenPlane> {
        let mut plane = TokenPlane::default();
        let kiro_rows = self
            .client
            .query(
                &format!(
                    "SELECT account_name, auth_json::text, updated_at_ms
                     FROM llm_kiro_accounts a
                     WHERE updated_at_ms >= $1
                       AND a.status = 'active'
                       AND NOT {}",
                    super::super::route_candidates::KIRO_DISABLED_SQL
                ),
                &[&since_ms],
            )
            .await
            .context("load kiro token delta")?;
        for row in kiro_rows {
            let name: String = row.get("account_name");
            plane.kiro_auth.insert(name, TokenEntry {
                auth_json: row
                    .get::<_, Option<String>>("auth_json")
                    .unwrap_or_default()
                    .into(),
                updated_at_ms: row.get("updated_at_ms"),
                apply_seq: 0,
            });
        }
        let codex_rows = self
            .client
            .query(
                "SELECT account_name, auth_json::text, updated_at_ms
                 FROM llm_codex_accounts
                 WHERE updated_at_ms >= $1 AND status = 'active'",
                &[&since_ms],
            )
            .await
            .context("load codex token delta")?;
        for row in codex_rows {
            let name: String = row.get("account_name");
            plane.codex_auth.insert(name, TokenEntry {
                auth_json: row
                    .get::<_, Option<String>>("auth_json")
                    .unwrap_or_default()
                    .into(),
                updated_at_ms: row.get("updated_at_ms"),
                apply_seq: 0,
            });
        }
        Ok(plane)
    }

    pub(super) async fn load_dispatch_token_delta_for_names(
        &self,
        kiro_names: &[String],
        codex_names: &[String],
    ) -> anyhow::Result<TokenPlane> {
        let mut plane = TokenPlane::default();
        if !kiro_names.is_empty() {
            let rows = self
                .client
                .query(
                    &format!(
                        "SELECT account_name, auth_json::text, updated_at_ms
                         FROM llm_kiro_accounts a
                         WHERE account_name = ANY($1)
                           AND a.status = 'active'
                           AND NOT {}",
                        super::super::route_candidates::KIRO_DISABLED_SQL
                    ),
                    &[&kiro_names],
                )
                .await
                .context("load kiro token delta by names")?;
            for row in rows {
                let name: String = row.get("account_name");
                plane.kiro_auth.insert(name, TokenEntry {
                    auth_json: row
                        .get::<_, Option<String>>("auth_json")
                        .unwrap_or_default()
                        .into(),
                    updated_at_ms: row.get("updated_at_ms"),
                    apply_seq: 0,
                });
            }
        }
        if !codex_names.is_empty() {
            let rows = self
                .client
                .query(
                    "SELECT account_name, auth_json::text, updated_at_ms
                     FROM llm_codex_accounts
                     WHERE account_name = ANY($1) AND status = 'active'",
                    &[&codex_names],
                )
                .await
                .context("load codex token delta by names")?;
            for row in rows {
                let name: String = row.get("account_name");
                plane.codex_auth.insert(name, TokenEntry {
                    auth_json: row
                        .get::<_, Option<String>>("auth_json")
                        .unwrap_or_default()
                        .into(),
                    updated_at_ms: row.get("updated_at_ms"),
                    apply_seq: 0,
                });
            }
        }
        Ok(plane)
    }

    async fn load_dispatch_groups(&self) -> anyhow::Result<hashbrown::HashMap<String, GroupEntry>> {
        let mut groups = hashbrown::HashMap::new();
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
        proxy_context: &super::super::ProviderProxyResolutionContext,
    ) -> anyhow::Result<hashbrown::HashMap<String, AnthropicChannelEntry>> {
        let mut channels = hashbrown::HashMap::new();
        for row in self.list_anthropic_upstream_channel_rows(false).await? {
            let (proxy, routing_error) =
                match super::super::proxy_support::resolve_provider_proxy_config_from_context(
                    &row.proxy_mode,
                    row.proxy_config_id.as_deref(),
                    proxy_context,
                ) {
                    Ok(proxy) => (proxy, None),
                    Err(error) => {
                        tracing::warn!(
                            channel = %row.channel_name,
                            error = %error,
                            "dispatch cache channel is unroutable"
                        );
                        (None, Some(format!("proxy configuration invalid: {error}")))
                    },
                };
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
                routing_error,
                updated_at_ms: row.updated_at_ms,
                apply_seq: 0,
            });
        }
        Ok(channels)
    }

    pub(crate) async fn load_dispatch_account_auth(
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

    pub(super) async fn load_auth_plane(
        &self,
        replica: &mut DispatchReplica,
    ) -> anyhow::Result<()> {
        let kiro_rows = self
            .client
            .query(
                &format!(
                    "SELECT account_name, auth_json::text, updated_at_ms
                     FROM llm_kiro_accounts a
                     WHERE a.status = 'active' AND NOT {}",
                    super::super::route_candidates::KIRO_DISABLED_SQL
                ),
                &[],
            )
            .await
            .context("load kiro auth plane")?;
        for row in kiro_rows {
            let name: String = row.get("account_name");
            replica.tokens.kiro_auth.insert(name, TokenEntry {
                auth_json: row
                    .get::<_, Option<String>>("auth_json")
                    .unwrap_or_default()
                    .into(),
                updated_at_ms: row.get("updated_at_ms"),
                apply_seq: 0,
            });
        }
        let codex_rows = self
            .client
            .query(
                "SELECT account_name, auth_json::text, updated_at_ms
                 FROM llm_codex_accounts WHERE status = 'active'",
                &[],
            )
            .await
            .context("load codex auth plane")?;
        for row in codex_rows {
            let name: String = row.get("account_name");
            replica.tokens.codex_auth.insert(name, TokenEntry {
                auth_json: row
                    .get::<_, Option<String>>("auth_json")
                    .unwrap_or_default()
                    .into(),
                updated_at_ms: row.get("updated_at_ms"),
                apply_seq: 0,
            });
        }
        Ok(())
    }
}
