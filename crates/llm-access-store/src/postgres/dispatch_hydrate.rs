//! Uncached Postgres snapshot used by the local-dispatch background actor.

use std::sync::{Arc, Weak};

use anyhow::Context;
use async_trait::async_trait;
use llm_access_core::store::{self as core_store, PROVIDER_CODEX, PROVIDER_KIRO};

use super::{
    cache_convert::{
        build_cached_kiro_account_view, cached_codex_account_view_from_row,
        proxy_from_cached_option,
    },
    json::non_negative_i64_to_u64,
    PostgresControlRepository,
};
use crate::{
    local_dispatch_cache::{
        AccountAuthRow, CodexRoutingEntry, DispatchReplica, DispatchSource, KeyDispatchEntry,
        KeyRoutePolicy, KiroRoutingEntry, TokenEntry,
    },
    records::KeyBundle,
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
        replica.routing.hydrated_at_ms = started_at_ms;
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
            let entry = key_entry_from_bundle(&bundle, selected);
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
        Ok(replica)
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
            });
        }
        Ok(())
    }
}

fn kiro_entry_from_view(view: crate::request_cache::CachedKiroAccountView) -> KiroRoutingEntry {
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
        status_refreshed_at_ms: 0,
        status_apply_seq: 0,
    }
}

fn codex_entry_from_view(view: crate::request_cache::CachedCodexAccountView) -> CodexRoutingEntry {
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
    }
}

fn key_entry_from_bundle(bundle: &KeyBundle, selected: Vec<String>) -> KeyDispatchEntry {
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
        key_updated_at_ms: bundle.key.updated_at_ms,
        apply_seq: 0,
        policy: KeyRoutePolicy {
            upstream_headers_timeout_ms: 0,
            stream_idle_timeout_ms: 0,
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
            model_group_preferred_account_names: Default::default(),
            cache_kmodels_json: "{}".to_string(),
            cache_policy_json: bundle
                .route
                .kiro_cache_policy_override_json
                .clone()
                .unwrap_or_else(|| "{}".to_string()),
            context_usage_min_request_tokens: 0,
            compact_trigger_tokens: 0,
            prefix_cache_mode: "off".to_string(),
            prefix_cache_max_tokens: 0,
            prefix_cache_entry_ttl_seconds: 0,
            conversation_anchor_max_entries: 0,
            conversation_anchor_ttl_seconds: 0,
            billable_model_multipliers_json: bundle
                .route
                .kiro_billable_model_multipliers_override_json
                .clone()
                .unwrap_or_else(|| "{}".to_string()),
            request_max_concurrency: bundle
                .route
                .request_max_concurrency
                .and_then(non_negative_i64_to_u64),
            request_min_start_interval_ms: bundle
                .route
                .request_min_start_interval_ms
                .and_then(non_negative_i64_to_u64),
            preferred_pool_strategy: bundle.route.preferred_pool_strategy.clone(),
            status_refresh_interval_seconds: 0,
            codex_fast_enabled: bundle.route.codex_fast_enabled,
            codex_strict_session_rejection_enabled: bundle
                .route
                .codex_strict_session_rejection_enabled,
            codex_image_generation_enabled: bundle.route.codex_image_generation_enabled,
            codex_image_direct_generation_enabled: bundle
                .route
                .codex_image_direct_generation_enabled,
            anthropic_upstream_pool_mode: bundle.route.kiro_anthropic_upstream_pool_mode.clone(),
            model_channel_preferences: Default::default(),
        },
    }
}
