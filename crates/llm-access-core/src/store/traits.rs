//! Storage trait contracts: every `*Store` trait plus the `UsageEventSink`,
//! defining the read/write surface that backends (Postgres/DuckDB) implement
//! and that provider runtimes consume.


use super::{
    account_usage::{AdminAccountUsageSummary, AdminModelTokenPrice, UpsertAdminModelTokenPrice},
    anthropic_upstream::{
        AdminAnthropicUpstreamChannel, AdminAnthropicUpstreamChannelPatch,
        AdminAnthropicUpstreamChannelsPage, AdminAnthropicUpstreamModelsStatusUpdate,
        AdminAnthropicUpstreamProbeTarget, AdminAnthropicUpstreamTestStatusUpdate,
        AnthropicUpstreamChannelUsageDelta, NewAdminAnthropicUpstreamChannel,
        ProviderAnthropicUpstreamResolution, ProviderAnthropicUpstreamRoute,
    },
    config::AdminRuntimeConfig,
    groups::{
        AdminAccountGroup, AdminAccountGroupOption, AdminAccountGroupPatch, AdminAccountGroupsPage,
        NewAdminAccountGroup,
    },
    keys::{
        apply_admin_key_query, summarize_admin_keys, AdminKey, AdminKeyPageQuery, AdminKeyPatch,
        AdminKeysPage, AdminPageRequest, NewAdminKey,
    },
    kiro_account::{
        AdminKiroAccount, AdminKiroAccountPageQuery, AdminKiroAccountPatch, AdminKiroAccountsPage,
        AdminKiroBalanceView, AdminKiroStatusCacheUpdate, KiroStatusRefreshTarget,
        NewAdminKiroAccount,
    },
    kiro_model_profile::{AdminKiroModelProfile, UpsertAdminKiroModelProfile},
    managed_account::{
        ManagedAccount, ManagedAccountCredential, ManagedAccountPatch, ManagedAccountRoute,
        NewManagedAccount,
    },
    moderation::{
        AdminModerationBannedSessionPageQuery, AdminModerationKeywordPageQuery,
        ModerationAllowlistKeyword, ModerationAllowlistKeywordsPage, ModerationBannedSession,
        ModerationBannedSessionDetail, ModerationBannedSessionsPage, ModerationCategory,
        ModerationKeyword, ModerationKeywordImportOutcome, ModerationKeywordsPage,
        ModerationRuntimeSnapshot, NewModerationAllowlistKeyword, NewModerationBannedSession,
        NewModerationCategory, NewModerationKeyword,
    },
    proxy::{
        AdminProxyBinding, AdminProxyConfig, AdminProxyConfigPatch, AdminProxyEndpointCheckUpdate,
        AdminProxyTrafficSnapshot, NewAdminProxyConfig,
    },
    public::{
        AdminReviewQueueAction, AdminReviewQueueQuery, AdminSponsorRequest,
        AdminSponsorRequestsPage, AdminTokenRequest, AdminTokenRequestsPage,
        NewPublicSponsorRequest, NewPublicTokenRequest, PublicAccessKey, PublicSponsor,
        PublicUsageLookupKey,
    },
    routes::{AuthenticatedKey, KiroRouteResolveReport, ProviderKiroAuthUpdate, ProviderKiroRoute},
    upstream_model_catalog::UpstreamModelCatalog,
    usage::{
        AdminLegacyKiroProxyMigration, KiroLatencyRankingQuery, KiroLatencyRankingSnapshot,
        ProxyTrafficQuery, ProxyTrafficSnapshot, UsageChartPoint, UsageEventPage, UsageEventQuery,
        UsageEventScan, UsageFilterOptions, UsageMetricsQuery, UsageMetricsSnapshot,
        UsageRollupApplyReport, UsageRollupBatch,
    },
};
use crate::{provider::ProviderType, usage::UsageEvent};

/// Admin queries for durable upstream-account usage and model prices.
#[llm_access_erased::erased(ErasedAdminAccountUsageStore)]
pub trait AdminAccountUsageStore: Send + Sync {
    /// Latest model and timestamp for each account on one inventory page.
    fn latest_account_usage(
        &self,
        provider_type: ProviderType,
        names: &[String],
    ) -> impl std::future::Future<
        Output = anyhow::Result<std::collections::BTreeMap<String, super::AdminLatestAccountUsage>>,
    > + Send;

    /// Load cumulative token and current-price cost details for one account.
    fn get_admin_account_usage(
        &self,
        provider_type: ProviderType,
        account_name: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminAccountUsageSummary>>> + Send;

    /// List configured model prices for both provider namespaces.
    fn list_admin_model_token_prices(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<AdminModelTokenPrice>>> + Send;

    /// Create or replace one exact provider/model price row.
    fn upsert_admin_model_token_price(
        &self,
        price: UpsertAdminModelTokenPrice,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminModelTokenPrice>> + Send;

    /// Delete one exact provider/model price row.
    fn delete_admin_model_token_price(
        &self,
        provider_type: ProviderType,
        model: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<bool>> + Send;
}


/// Admission retained through request processing and durable usage handoff.
pub trait UsageRequestLease: Send + Sync + std::fmt::Debug {
    /// Include completed payloads before waiting for the journal writer.
    fn account_payload_bytes(&self, bytes: usize);
}

/// Control-plane queries used by request handlers.
#[llm_access_erased::erased(ErasedControlStore)]
pub trait ControlStore: Send + Sync {
    /// Try reserving usage capacity without waiting, including for rejection
    /// audits.
    fn reserve_usage_request(
        &self,
        _body_bytes: usize,
    ) -> anyhow::Result<Option<std::sync::Arc<dyn UsageRequestLease>>> {
        Ok(None)
    }

    /// Reserve before reading a request body, waiting within the producer
    /// deadline.
    fn reserve_usage_request_wait(
        &self,
        body_bytes: usize,
    ) -> impl std::future::Future<
        Output = anyhow::Result<Option<std::sync::Arc<dyn UsageRequestLease>>>,
    > + Send {
        async move {
        self.reserve_usage_request(body_bytes)
        }
    }

    /// Transfer request admission together with its terminal usage record.
    fn apply_usage_rollup_reserved(
        &self,
        event: UsageEvent,
        _lease: Option<std::sync::Arc<dyn UsageRequestLease>>,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send {
        async move {
        self.apply_usage_rollup_owned(event).await
        }
    }



    /// Authenticate a bearer secret by hashing it and loading the key state.
    fn authenticate_bearer_secret(
        &self,
        secret: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AuthenticatedKey>>> + Send;

    /// Increment usage counters for a key after a usage event is accepted.
    fn apply_usage_rollup(
        &self,
        event: &UsageEvent,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;

    /// Increment usage counters for one owned usage event.
    fn apply_usage_rollup_owned(
        &self,
        event: UsageEvent,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send {
        async move {
        self.apply_usage_rollup(&event).await
        }
    }


    /// Increment direct Anthropic upstream channel counters observed on the
    /// hot path.
    fn record_anthropic_upstream_channel_usage(
        &self,
        channel_name: &str,
        delta: AnthropicUpstreamChannelUsageDelta,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;

    /// Persist the latest hot-path failure for one direct Anthropic upstream
    /// channel so admins can see why routing is skipping it.
    fn record_anthropic_upstream_channel_error(
        &self,
        channel_name: &str,
        error: &str,
        occurred_at_ms: i64,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send {
        async move {
        let _ = (channel_name, error, occurred_at_ms);
        Ok(())
        }
    }
}

/// Global Kiro model-profile management.
#[llm_access_erased::erased(ErasedAdminKiroModelStore)]
pub trait AdminKiroModelStore: Send + Sync {
    /// List all persisted custom models and built-in overrides.
    fn list_admin_kiro_model_profiles(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<AdminKiroModelProfile>>> + Send;

    /// Create or replace one persisted model profile.
    fn upsert_admin_kiro_model_profile(
        &self,
        profile: UpsertAdminKiroModelProfile,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminKiroModelProfile>> + Send;

    /// Delete a custom model profile by public identifier.
    fn delete_admin_kiro_model_profile(
        &self,
        model_id: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminKiroModelProfile>>> + Send;
}

/// Persisted upstream model catalogs that seed provider model registries.
#[llm_access_erased::erased(ErasedAdminModelCatalogStore)]
pub trait AdminModelCatalogStore: Send + Sync {
    /// Load the persisted catalog for one provider.
    fn get_upstream_model_catalog(
        &self,
        provider_type: ProviderType,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<UpstreamModelCatalog>>> + Send;

    /// Create or replace the persisted catalog for one provider.
    fn put_upstream_model_catalog(
        &self,
        catalog: &UpstreamModelCatalog,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;
}

/// Provider route/account resolution used by data-plane dispatch.
#[llm_access_erased::erased(ErasedProviderRouteStore)]
pub trait ProviderRouteStore: Send + Sync {
    /// Apply one observation, or claim tonight's single check atomically.
    fn update_kiro_claude_history(
        &self,
        _name: &str,
        _identity_digest: &str,
        _update: super::KiroClaudeUpdate,
    ) -> impl std::future::Future<Output = anyhow::Result<bool>> + Send {
        async { Ok(false) }
    }

    /// Read only the evidence belonging to this private inventory page.
    fn kiro_claude_history(
        &self,
        _names: &[String],
    ) -> impl std::future::Future<Output = anyhow::Result<super::KiroClaudeHistories>> + Send {
        async { Ok(Default::default()) }
    }

    /// Load completed inventories for lazy pool admission. Stores without a
    /// shared cache can reuse their existing history reader.
    fn kiro_pool_catalogs(
        &self,
        lookups: &[super::KiroCatalogLookup],
    ) -> impl std::future::Future<Output = anyhow::Result<super::KiroPoolCatalogs>> + Send {
        async move {
            let names = lookups
                .iter()
                .map(|lookup| lookup.name.clone())
                .collect::<Vec<_>>();
            let history = self.kiro_claude_history(&names).await?;
            Ok(super::pool_catalogs_from_history(lookups, history))
        }
    }

    /// Background inventory loads may use a larger cache I/O budget.
    /// Alternate stores keep the same validation as on-demand admission.
    fn warm_kiro_pool_catalogs(
        &self,
        lookups: &[super::KiroCatalogLookup],
    ) -> impl std::future::Future<Output = anyhow::Result<super::KiroPoolCatalogs>> + Send {
        self.kiro_pool_catalogs(lookups)
    }

    /// Resolve Cursor account candidates allowed by an authenticated key.
    fn resolve_cursor_route_candidates(
        &self,
        _key: &AuthenticatedKey,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<ManagedAccountRoute>>> + Send {
        async move {
        Ok(Vec::new())
        }
    }

    /// Resolve the Kiro account to use for an authenticated key.
    fn resolve_kiro_route(
        &self,
        key: &AuthenticatedKey,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<ProviderKiroRoute>>> + Send;

    /// Resolve all Kiro account candidates for one authenticated key.
    fn resolve_kiro_route_candidates(
        &self,
        key: &AuthenticatedKey,
    ) -> impl std::future::Future<Output = anyhow::Result<KiroRouteResolveReport>> + Send {
        async move {
        Ok(KiroRouteResolveReport::from_routes(
            self.resolve_kiro_route(key).await?.into_iter().collect(),
        ))
        }
    }

    /// Resolve all direct Anthropic upstream candidates for one Kiro key.
    fn resolve_anthropic_upstream_route_candidates(
        &self,
        _key: &AuthenticatedKey,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<ProviderAnthropicUpstreamRoute>>> + Send
    {
        async move {
        Ok(Vec::new())
        }
    }

    /// Resolve the key-level direct Anthropic pool mode and candidates from a
    /// single consistent request snapshot.
    fn resolve_anthropic_upstream_resolution(
        &self,
        key: &AuthenticatedKey,
    ) -> impl std::future::Future<Output = anyhow::Result<ProviderAnthropicUpstreamResolution>> + Send
    {
        async move {
        let pool_mode = self.resolve_anthropic_upstream_pool_mode(key).await?;
        let routes = self
            .resolve_anthropic_upstream_route_candidates(key)
            .await?;
        Ok(ProviderAnthropicUpstreamResolution {
            pool_mode,
            model_channel_preferences: std::collections::BTreeMap::new(),
            routes,
            kiro_snapshot_timing: super::KiroRouteResolveTiming::default(),
        })
        }
    }

    /// Resolve only the per-key direct Anthropic pool mode. This lets the
    /// data plane distinguish `disabled` from `only` with no usable channels.
    fn resolve_anthropic_upstream_pool_mode(
        &self,
        _key: &AuthenticatedKey,
    ) -> impl std::future::Future<Output = anyhow::Result<String>> + Send {
        async move {
        Ok(super::default_anthropic_upstream_pool_mode())
        }
    }

    /// Reload one active Kiro account route by account name.
    fn resolve_kiro_account_route(
        &self,
        _account_name: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<ProviderKiroRoute>>> + Send {
        async move {
        Ok(None)
        }
    }

    /// Persist a refreshed Kiro credential snapshot.
    fn save_kiro_auth_update(
        &self,
        update: ProviderKiroAuthUpdate,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;


    /// Disable only the account snapshot for which the provider reported a
    /// suspension. A false result indicates that the caller's snapshot is no
    /// longer current.
    fn suspend_kiro_account(
        &self,
        _account_name: &str,
        _expected_auth_json: &str,
        _checked_at_ms: i64,
    ) -> impl std::future::Future<Output = anyhow::Result<bool>> + Send {
        async move { anyhow::bail!("account suspension storage unavailable") }
    }

    /// Persist a hot-path Kiro account quota-exhausted marker.
    fn mark_kiro_account_quota_exhausted(
        &self,
        _account_name: &str,
        _error_message: &str,
        _checked_at_ms: i64,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send {
        async move {
        Ok(())
        }
    }

    /// Persist a Kiro account status-cache update produced on the hot path.
    fn save_kiro_status_cache_update(
        &self,
        _update: AdminKiroStatusCacheUpdate,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send {
        async move {
        Ok(())
        }
    }
}

/// Admin CRUD for managed Cursor OAuth accounts.
#[llm_access_erased::erased(ErasedManagedAccountStore)]
pub trait ManagedAccountStore: Send + Sync {
    /// List all Cursor accounts.
    fn list_managed_accounts(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<ManagedAccount>>> + Send;

    /// Get one Cursor account by its stable name.
    fn get_managed_account(
        &self,
        name: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<ManagedAccount>>> + Send;

    /// Load secret credential material and its resolved proxy for an
    /// authenticated administrative upstream refresh.
    fn get_managed_account_credential(
        &self,
        name: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<ManagedAccountCredential>>> + Send;

    /// Create one Cursor account.
    fn create_managed_account(
        &self,
        account: NewManagedAccount,
    ) -> impl std::future::Future<Output = anyhow::Result<ManagedAccount>> + Send;

    /// Patch one Cursor account.
    fn patch_managed_account(
        &self,
        name: &str,
        patch: ManagedAccountPatch,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<ManagedAccount>>> + Send;

    /// Delete one Cursor account.
    fn delete_managed_account(
        &self,
        name: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<ManagedAccount>>> + Send;
}

/// Admin direct Anthropic upstream channel management queries used by the Kiro
/// gateway surface.
#[llm_access_erased::erased(ErasedAdminAnthropicUpstreamStore)]
pub trait AdminAnthropicUpstreamStore: Send + Sync {
    /// List all direct Anthropic upstream channels.
    fn list_admin_anthropic_upstream_channels(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<AdminAnthropicUpstreamChannel>>> + Send;

    /// List one page of direct Anthropic upstream channels.
    fn list_admin_anthropic_upstream_channels_page(
        &self,
        page: AdminPageRequest,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminAnthropicUpstreamChannelsPage>> + Send
    {
        async move {
        let channels = self.list_admin_anthropic_upstream_channels().await?;
        let total = channels.len();
        let start = page.offset.min(total);
        let end = page.offset.saturating_add(page.limit).min(total);
        let rows = channels[start..end].to_vec();
        Ok(AdminAnthropicUpstreamChannelsPage {
            has_more: page.has_more(rows.len(), total),
            channels: rows,
            total,
            limit: page.limit,
            offset: page.offset,
        })
        }
    }

    /// Create or replace one direct Anthropic upstream channel.
    fn create_admin_anthropic_upstream_channel(
        &self,
        channel: NewAdminAnthropicUpstreamChannel,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminAnthropicUpstreamChannel>> + Send;

    /// Patch one direct Anthropic upstream channel.
    fn patch_admin_anthropic_upstream_channel(
        &self,
        name: &str,
        patch: AdminAnthropicUpstreamChannelPatch,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminAnthropicUpstreamChannel>>> + Send;

    /// Delete one direct Anthropic upstream channel.
    fn delete_admin_anthropic_upstream_channel(
        &self,
        name: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminAnthropicUpstreamChannel>>> + Send;

    /// Load a direct Anthropic channel for an admin probe, including secret
    /// material. This must never be returned directly to frontend callers.
    fn load_admin_anthropic_upstream_probe_target(
        &self,
        _name: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminAnthropicUpstreamProbeTarget>>>
           + Send {
        async move {
        Ok(None)
        }
    }

    /// Persist latest `/models` refresh state.
    fn save_admin_anthropic_upstream_models_status(
        &self,
        _name: &str,
        _update: AdminAnthropicUpstreamModelsStatusUpdate,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminAnthropicUpstreamChannel>>> + Send
    {
        async move {
        Ok(None)
        }
    }

    /// Persist latest `/messages` test state.
    fn save_admin_anthropic_upstream_test_status(
        &self,
        _name: &str,
        _update: AdminAnthropicUpstreamTestStatusUpdate,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminAnthropicUpstreamChannel>>> + Send
    {
        async move {
        Ok(None)
        }
    }
}

/// Keyword moderation queries used by the request hot path (startup snapshot,
/// new ban records) and the admin review surface.
#[llm_access_erased::erased(ErasedAdminModerationStore)]
pub trait AdminModerationStore: Send + Sync {
    /// Load the compact runtime snapshot consumed by the in-memory gate:
    /// all keywords (with their categories), active banned session keys, and
    /// reviewed false-positive hits.
    fn load_moderation_runtime_snapshot(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<ModerationRuntimeSnapshot>> + Send;

    /// List all configured risk categories.
    fn list_moderation_categories(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<ModerationCategory>>> + Send;

    /// Insert categories in bulk, skipping ones whose code already exists.
    fn add_moderation_categories(
        &self,
        categories: Vec<NewModerationCategory>,
    ) -> impl std::future::Future<Output = anyhow::Result<usize>> + Send;

    /// Delete one category by code. Returns the deleted category when found.
    /// Implementations should refuse deletion while keywords still reference
    /// it.
    fn delete_moderation_category(
        &self,
        code: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<ModerationCategory>>> + Send;

    /// List all configured moderation keywords with their categories for
    /// runtime snapshots.
    fn list_moderation_keywords(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<ModerationKeyword>>> + Send;

    /// List a page of configured moderation keywords for the admin console.
    fn list_moderation_keywords_page(
        &self,
        page: AdminPageRequest,
        query: &AdminModerationKeywordPageQuery,
    ) -> impl std::future::Future<Output = anyhow::Result<ModerationKeywordsPage>> + Send;

    /// Insert keywords in bulk, skipping ones that already exist.
    fn add_moderation_keywords(
        &self,
        keywords: Vec<NewModerationKeyword>,
    ) -> impl std::future::Future<Output = anyhow::Result<ModerationKeywordImportOutcome>> + Send;

    /// Delete one keyword by id and release its unreviewed active bans. Returns
    /// the deleted keyword when found.
    fn delete_moderation_keyword(
        &self,
        id: i64,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<ModerationKeyword>>> + Send;

    /// List all configured allowlist phrases for runtime snapshots.
    fn list_moderation_allowlist_keywords(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<ModerationAllowlistKeyword>>> + Send;

    /// List a page of configured allowlist phrases for the admin console.
    fn list_moderation_allowlist_keywords_page(
        &self,
        page: AdminPageRequest,
        query: &AdminModerationKeywordPageQuery,
    ) -> impl std::future::Future<Output = anyhow::Result<ModerationAllowlistKeywordsPage>> + Send;

    /// Insert allowlist phrases in bulk, skipping ones that already exist.
    fn add_moderation_allowlist_keywords(
        &self,
        keywords: Vec<NewModerationAllowlistKeyword>,
    ) -> impl std::future::Future<Output = anyhow::Result<ModerationKeywordImportOutcome>> + Send;

    /// Delete one allowlist phrase by id.
    fn delete_moderation_allowlist_keyword(
        &self,
        id: i64,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<ModerationAllowlistKeyword>>> + Send;

    /// Persist one new banned session with its captured request payload.
    /// Returns `false` when the session key was already recorded.
    fn record_moderation_banned_session(
        &self,
        record: NewModerationBannedSession,
    ) -> impl std::future::Future<Output = anyhow::Result<bool>> + Send;

    /// List one page of banned sessions for the admin console.
    fn list_moderation_banned_sessions(
        &self,
        page: AdminPageRequest,
        query: &AdminModerationBannedSessionPageQuery,
    ) -> impl std::future::Future<Output = anyhow::Result<ModerationBannedSessionsPage>> + Send;

    /// Load one banned session including the captured request payload.
    fn get_moderation_banned_session(
        &self,
        id: i64,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<ModerationBannedSessionDetail>>> + Send;

    /// Set the review status (`banned`/`unbanned`) for one session record.
    /// Returns the updated card when found.
    fn set_moderation_banned_session_status(
        &self,
        id: i64,
        status: &str,
        review_note: Option<&str>,
        reviewed_at_ms: i64,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<ModerationBannedSession>>> + Send;

    /// Apply a review status to local-keyword sessions that share one non-empty
    /// `content_group_key` (sessions whose captured dialogue is byte-identical
    /// after normalization). Provider-authoritative `upstream-policy:*` rows
    /// are never group-mutated and require exact manual review.
    /// `exclude_session_id`, when set, leaves that one row untouched — the
    /// worker actions its representative individually (with a detailed note)
    /// and fans the decision out only to the *other* members. Returns the
    /// number of rows updated.
    ///
    /// Lets the AI review worker review one representative per content group
    /// and fan the decision out to the whole group in a single write.
    /// Defaults to a no-op so non-Postgres stores need not implement group
    /// review.
    fn review_moderation_content_group(
        &self,
        content_group_key: &str,
        status: &str,
        review_note: Option<&str>,
        reviewed_at_ms: i64,
        exclude_session_id: Option<i64>,
    ) -> impl std::future::Future<Output = anyhow::Result<u64>> + Send {
        async move {
        let _ = (content_group_key, status, review_note, reviewed_at_ms, exclude_session_id);
        Ok(0)
        }
    }
}

/// Public read-only queries used by unauthenticated public endpoints.
#[llm_access_erased::erased(ErasedPublicAccessStore)]
pub trait PublicAccessStore: Send + Sync {
    /// Current auth-cache TTL in seconds.
    fn auth_cache_ttl_seconds(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<u64>> + Send;

    /// Active, public-visible LLM gateway keys.
    fn list_public_access_keys(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<PublicAccessKey>>> + Send;
}

/// Public read-only community queries used by unauthenticated compatibility
/// endpoints.
#[llm_access_erased::erased(ErasedPublicCommunityStore)]
pub trait PublicCommunityStore: Send + Sync {
    /// Approved sponsor cards.
    fn list_public_sponsors(
        &self,
        limit: usize,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<PublicSponsor>>> + Send;
}

/// Public usage lookup queries used by unauthenticated public endpoints.
#[llm_access_erased::erased(ErasedPublicUsageStore)]
pub trait PublicUsageStore: Send + Sync {
    /// Load one key by its presented plaintext secret for public usage lookup.
    fn get_public_usage_key_by_secret(
        &self,
        secret: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<PublicUsageLookupKey>>> + Send;
}

/// Analytics queries over settled usage events.
#[llm_access_erased::erased(ErasedUsageAnalyticsStore)]
pub trait UsageAnalyticsStore: Send + Sync {
    /// List settled usage events.
    fn list_usage_events(
        &self,
        query: UsageEventQuery,
    ) -> impl std::future::Future<Output = anyhow::Result<UsageEventPage>> + Send;

    /// Bounded interactive read. Stores without an archive use one pass.
    fn scan_usage_events(
        &self,
        query: UsageEventQuery,
    ) -> impl std::future::Future<Output = anyhow::Result<UsageEventScan>> + Send {
        async move {
            self.list_usage_events(query)
                .await
                .map(|page| UsageEventScan::Ready(Box::new(page)))
        }
    }

    /// Load one settled usage event.
    fn get_usage_event(
        &self,
        event_id: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<UsageEvent>>> + Send;

    /// Inspect one route without requiring its large original payloads.
    fn inspect_usage_event(
        &self,
        event_id: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<super::UsageEventInspection>>> + Send
    {
        async move {
            Ok(self
                .get_usage_event(event_id)
                .await?
                .map(super::UsageEventInspection::from_event))
        }
    }

    /// Return chart buckets for one key.
    fn usage_chart_points(
        &self,
        key_id: &str,
        start_ms: i64,
        bucket_ms: i64,
        bucket_count: usize,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<UsageChartPoint>>> + Send;

    /// Return distinct model/account/endpoint values for filter autocomplete
    /// within the current usage query scope.
    fn list_usage_filter_options(
        &self,
        query: UsageEventQuery,
    ) -> impl std::future::Future<Output = anyhow::Result<UsageFilterOptions>> + Send;

    /// Return one recent operational monitoring snapshot.
    fn usage_metrics_snapshot(
        &self,
        query: UsageMetricsQuery,
    ) -> impl std::future::Future<Output = anyhow::Result<UsageMetricsSnapshot>> + Send;

    /// Return one proxy traffic snapshot.
    fn proxy_traffic_snapshot(
        &self,
        query: ProxyTrafficQuery,
    ) -> impl std::future::Future<Output = anyhow::Result<ProxyTrafficSnapshot>> + Send;

    /// Return the compact Kiro latency snapshot used by API-side routing.
    fn kiro_latency_ranking_snapshot(
        &self,
        _query: KiroLatencyRankingQuery,
    ) -> impl std::future::Future<Output = anyhow::Result<KiroLatencyRankingSnapshot>> + Send {
        async move {
        Ok(KiroLatencyRankingSnapshot::default())
        }
    }
}

/// Public write queries used by unauthenticated public endpoints.
#[llm_access_erased::erased(ErasedPublicSubmissionStore)]
pub trait PublicSubmissionStore: Send + Sync {
    /// Persist one public token request.
    fn create_public_token_request(
        &self,
        request: NewPublicTokenRequest,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;



    /// Persist one public sponsor request.
    fn create_public_sponsor_request(
        &self,
        request: NewPublicSponsorRequest,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;

    /// Persist the payment-email result for one public sponsor request.
    fn record_public_sponsor_payment_email_result(
        &self,
        request_id: &str,
        sent_at_ms: Option<i64>,
        failure_reason: Option<String>,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;
}

/// Admin runtime config queries used by the standalone frontend surface.
#[llm_access_erased::erased(ErasedAdminConfigStore)]
pub trait AdminConfigStore: Send + Sync {
    /// Load the current runtime config, or the built-in defaults if no row has
    /// been imported yet.
    fn get_admin_runtime_config(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminRuntimeConfig>> + Send;

    /// Persist a full runtime config row and return the stored view.
    fn update_admin_runtime_config(
        &self,
        config: AdminRuntimeConfig,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminRuntimeConfig>> + Send;
}

/// Admin key management queries used by the current frontend.
#[llm_access_erased::erased(ErasedAdminKeyStore)]
pub trait AdminKeyStore: Send + Sync {
    /// List all managed keys.
    fn list_admin_keys(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<AdminKey>>> + Send;

    /// Load one managed key by id.
    fn get_admin_key(
        &self,
        key_id: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminKey>>> + Send;

    /// Resolve the configured reviewer, following at most one explicit
    /// historical link. Both the Kiro and OpenCode gateways must attribute the
    /// same review.
    fn configured_kiro_reviewer(
        &self,
        id: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminKey>>> + Send {
        async move {
            let id = id.trim();
            if id.is_empty() {
                return Ok(None);
            }
            let Some(key) = self.get_admin_key(id).await? else { return Ok(None) };
            if key.id != id {
                return Ok(None);
            }
            if key.provider_type != super::PROVIDER_CODEX {
                return Ok(Some(key));
            }
            let Some(target) = key
                .fallback
                .review_kiro_key_id
                .as_deref()
                .map(str::trim)
                .filter(|target| !target.is_empty() && *target != id)
            else {
                return Ok(None);
            };
            Ok(self
                .get_admin_key(target)
                .await?
                .filter(|key| key.id == target))
        }
    }

    /// Verify an OpenCode review against both current records. Both HTTP
    /// entry points use this same link for admission and usage attribution.
    fn matches_review_link(
        &self,
        configured: Option<&str>,
        reviewer_id: &str,
        opencode_id: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<bool>> + Send {
        async move {
            let Some(configured) = configured else { return Ok(false) };
            let Some(key) = self.configured_kiro_reviewer(configured).await? else {
                return Ok(false);
            };
            if key.id != reviewer_id
                || !key.is_kiro_reviewer()
                || key.fallback.review_opencode_key_id.as_deref() != Some(opencode_id)
            {
                return Ok(false);
            }
            Ok(self
                .get_admin_key(opencode_id)
                .await?
                .is_some_and(|key| key.id == opencode_id && key.is_opencode_reviewer()))
        }
    }

    /// List one page of managed keys, optionally scoped to one provider.
    fn list_admin_keys_page(
        &self,
        provider_type: Option<&str>,
        page: AdminPageRequest,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminKeysPage>> + Send;

    /// List one filtered page of managed keys.
    fn list_admin_keys_filtered_page(
        &self,
        provider_type: Option<&str>,
        query: &AdminKeyPageQuery,
        page: AdminPageRequest,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminKeysPage>> + Send {
        async move {
        let mut keys = self.list_admin_keys().await?;
        if let Some(provider_type) = provider_type {
            keys.retain(|key| key.provider_type == provider_type);
        }
        let summary = summarize_admin_keys(&keys);
        apply_admin_key_query(&mut keys, query);
        let total = keys.len();
        let start = page.offset.min(total);
        let end = start.saturating_add(page.limit).min(total);
        let keys = keys[start..end].to_vec();
        Ok(AdminKeysPage {
            has_more: page.has_more(keys.len(), total),
            keys,
            summary,
            total,
            limit: page.limit,
            offset: page.offset,
        })
        }
    }

    /// Find one key that references an account group.
    fn find_admin_key_referencing_account_group(
        &self,
        provider_type: &str,
        group_id: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminKey>>> + Send;

    /// Create one managed key.
    fn create_admin_key(
        &self,
        key: NewAdminKey,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminKey>> + Send;

    /// Patch one managed key by id.
    fn patch_admin_key(
        &self,
        key_id: &str,
        patch: AdminKeyPatch,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminKey>>> + Send;

    /// Delete one managed key by id and return the removed row.
    fn delete_admin_key(
        &self,
        key_id: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminKey>>> + Send;
}

/// Admin account-group management queries used by the current frontend.
#[llm_access_erased::erased(ErasedAdminAccountGroupStore)]
pub trait AdminAccountGroupStore: Send + Sync {
    /// List all account groups for one provider.
    fn list_admin_account_groups(
        &self,
        provider_type: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<AdminAccountGroup>>> + Send;

    /// List one page of account groups for one provider.
    fn list_admin_account_groups_page(
        &self,
        provider_type: &str,
        page: AdminPageRequest,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminAccountGroupsPage>> + Send {
        async move {
        let groups = self.list_admin_account_groups(provider_type).await?;
        let total = groups.len();
        let start = page.offset.min(total);
        let end = start.saturating_add(page.limit).min(total);
        let groups = groups[start..end].to_vec();
        Ok(AdminAccountGroupsPage {
            has_more: page.has_more(groups.len(), total),
            groups,
            total,
            limit: page.limit,
            offset: page.offset,
        })
        }
    }

    /// List lightweight account-group selector options for one provider.
    fn list_admin_account_group_options(
        &self,
        provider_type: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<AdminAccountGroupOption>>> + Send
    {
        async move {
        Ok(self
            .list_admin_account_groups(provider_type)
            .await?
            .into_iter()
            .map(|group| AdminAccountGroupOption {
                account_count: group.account_names.len(),
                single_account_name: (group.account_names.len() == 1)
                    .then(|| group.account_names[0].clone()),
                id: group.id,
                provider_type: group.provider_type,
                name: group.name,
            })
            .collect())
        }
    }

    /// Create one account group.
    fn create_admin_account_group(
        &self,
        group: NewAdminAccountGroup,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminAccountGroup>> + Send;

    /// Patch one account group by id.
    fn patch_admin_account_group(
        &self,
        group_id: &str,
        patch: AdminAccountGroupPatch,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminAccountGroup>>> + Send;

    /// Delete one account group by id and return the removed row.
    fn delete_admin_account_group(
        &self,
        group_id: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminAccountGroup>>> + Send;
}

/// Admin reusable proxy configuration queries used by the current frontend.
#[llm_access_erased::erased(ErasedAdminProxyStore)]
pub trait AdminProxyStore: Send + Sync {
    /// List all proxy configs.
    fn list_admin_proxy_configs(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<AdminProxyConfig>>> + Send;

    /// Load one proxy config by id.
    fn get_admin_proxy_config(
        &self,
        proxy_id: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminProxyConfig>>> + Send;

    /// Create one proxy config.
    fn create_admin_proxy_config(
        &self,
        proxy: NewAdminProxyConfig,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminProxyConfig>> + Send;

    /// Patch one proxy config by id.
    fn patch_admin_proxy_config(
        &self,
        proxy_id: &str,
        patch: AdminProxyConfigPatch,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminProxyConfig>>> + Send;

    /// Persist the latest endpoint connectivity check for this node scope.
    fn record_admin_proxy_endpoint_check(
        &self,
        _update: AdminProxyEndpointCheckUpdate,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminProxyConfig>>> + Send {
        async move {
        anyhow::bail!("proxy endpoint checks are not supported by this store")
        }
    }

    /// Persist the latest manually refreshed traffic snapshot for one proxy
    /// config.
    fn record_admin_proxy_traffic_snapshot(
        &self,
        _proxy_id: &str,
        _snapshot: AdminProxyTrafficSnapshot,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminProxyConfig>>> + Send {
        async move {
        anyhow::bail!("proxy traffic snapshots are not supported by this store")
        }
    }

    /// Delete one proxy config by id and return the removed row.
    fn delete_admin_proxy_config(
        &self,
        proxy_id: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminProxyConfig>>> + Send;

    /// Reset the current node-local override for one proxy config.
    fn reset_admin_proxy_config_override(
        &self,
        _proxy_id: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminProxyConfig>>> + Send {
        async move {
        anyhow::bail!("proxy config overrides are not supported by this store")
        }
    }

    /// List effective provider-level proxy bindings.
    fn list_admin_proxy_bindings(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<AdminProxyBinding>>> + Send;

    /// Update or clear one provider-level proxy binding.
    fn update_admin_proxy_binding(
        &self,
        provider_type: &str,
        proxy_config_id: Option<String>,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminProxyBinding>> + Send;

    /// Import legacy embedded Kiro proxy fields into shared proxy configs.
    fn import_legacy_kiro_proxy_configs(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminLegacyKiroProxyMigration>> + Send;
}


/// Admin Kiro account management queries used by the current frontend.
#[llm_access_erased::erased(ErasedAdminKiroAccountStore)]
pub trait AdminKiroAccountStore: Send + Sync {
    /// Read persisted security changes without consulting an upstream.
    fn kiro_security_brief(
        &self,
        _filter: super::KiroSecurityFilter,
    ) -> impl std::future::Future<Output = anyhow::Result<super::KiroSecurityBrief>> + Send {
        async { anyhow::bail!("Kiro security history is unavailable") }
    }

    /// List all persisted Kiro accounts with cached status information.
    fn list_admin_kiro_accounts(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<AdminKiroAccount>>> + Send;

    /// List one page of persisted Kiro accounts.
    fn list_admin_kiro_accounts_page(
        &self,
        page: AdminPageRequest,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminKiroAccountsPage>> + Send;

    /// List one page of persisted Kiro accounts, optionally filtered by
    /// account-name prefix, free-text query, or actionable issue kind.
    fn list_admin_kiro_accounts_filtered_page(
        &self,
        query: &AdminKiroAccountPageQuery,
        page: AdminPageRequest,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminKiroAccountsPage>> + Send;

    /// List the minimal Kiro account fields needed by background status
    /// refresh.
    fn list_kiro_status_refresh_targets(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<KiroStatusRefreshTarget>>> + Send;

    /// Create or replace one Kiro account.
    fn create_admin_kiro_account(
        &self,
        account: NewAdminKiroAccount,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminKiroAccount>> + Send;

    /// Patch one Kiro account.
    fn patch_admin_kiro_account(
        &self,
        name: &str,
        patch: AdminKiroAccountPatch,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminKiroAccount>>> + Send;

    /// Delete one Kiro account.
    fn delete_admin_kiro_account(
        &self,
        name: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminKiroAccount>>> + Send;

    /// Return the cached Kiro balance for one account.
    fn get_admin_kiro_balance(
        &self,
        name: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminKiroBalanceView>>> + Send;

    /// Resolve a single Kiro account as a provider route for admin refreshes.
    fn resolve_admin_kiro_account_route(
        &self,
        name: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<ProviderKiroRoute>>> + Send;

    /// Persist one Kiro status-cache update.
    fn save_admin_kiro_status_cache(
        &self,
        update: AdminKiroStatusCacheUpdate,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;
}

/// Admin review queue queries used by the current frontend.
#[llm_access_erased::erased(ErasedAdminReviewQueueStore)]
pub trait AdminReviewQueueStore: Send + Sync {
    /// Load one token request.
    fn get_admin_token_request(
        &self,
        request_id: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminTokenRequest>>> + Send;

    /// List token requests.
    fn list_admin_token_requests(
        &self,
        query: AdminReviewQueueQuery,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminTokenRequestsPage>> + Send;



    /// Load one sponsor request.
    fn get_admin_sponsor_request(
        &self,
        request_id: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminSponsorRequest>>> + Send;

    /// List sponsor requests.
    fn list_admin_sponsor_requests(
        &self,
        query: AdminReviewQueueQuery,
    ) -> impl std::future::Future<Output = anyhow::Result<AdminSponsorRequestsPage>> + Send;

    /// Claim a pending request and create exactly one key in the same
    /// transaction. A missing or finalized request returns `None` and must not
    /// trigger email.
    fn issue_admin_token_request(
        &self,
        request_id: &str,
        key: &NewAdminKey,
        action: AdminReviewQueueAction,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminTokenRequest>>> + Send;

    /// Reject a token request and disable any partially issued key.
    fn reject_admin_token_request(
        &self,
        request_id: &str,
        action: AdminReviewQueueAction,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminTokenRequest>>> + Send;





    /// Approve one sponsor request.
    fn approve_admin_sponsor_request(
        &self,
        request_id: &str,
        action: AdminReviewQueueAction,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<AdminSponsorRequest>>> + Send;

    /// Delete one sponsor request from admin review/history.
    fn delete_admin_sponsor_request(
        &self,
        request_id: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<bool>> + Send;
}

/// Public read-only queries for compatibility status endpoints.
#[llm_access_erased::erased(ErasedPublicStatusStore)]
pub trait PublicStatusStore: Send + Sync {

}

/// Analytics sink used by provider runtimes.
#[llm_access_erased::erased(ErasedUsageEventSink)]
pub trait UsageEventSink: Send + Sync {
    /// Persist diagnostics and their recovery delta in one journal commit.
    /// Non-journal sinks retain their existing event-only behavior.
    fn append_accounted_usage_events(
        &self,
        events: &[UsageEvent],
        _rollup: &UsageRollupBatch,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send {
        async move {
        self.append_usage_events(events).await
        }
    }

    /// Persist a batch of usage events.
    fn append_usage_events(
        &self,
        events: &[UsageEvent],
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;

    /// Persist one usage event.
    fn append_usage_event(
        &self,
        event: &UsageEvent,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send {
        async move {
        self.append_usage_events(std::slice::from_ref(event)).await
        }
    }

    /// Persist an owned batch of usage events.
    fn append_usage_events_owned(
        &self,
        events: Vec<UsageEvent>,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send {
        async move {
        self.append_usage_events(&events).await
        }
    }
}

/// Idempotent control-plane usage rollup sink used by the billing/quota path.
#[llm_access_erased::erased(ErasedUsageRollupBatchSink)]
pub trait UsageRollupBatchSink: Send + Sync {
    /// Apply durable rollup batches exactly once by `batch_id`.
    fn apply_usage_rollup_batches(
        &self,
        batches: &[UsageRollupBatch],
    ) -> impl std::future::Future<Output = anyhow::Result<UsageRollupApplyReport>> + Send;

    /// Prune idempotency markers older than the guaranteed replay horizon.
    fn prune_usage_rollup_batch_markers(
        &self,
        _applied_before_ms: i64,
    ) -> impl std::future::Future<Output = anyhow::Result<u64>> + Send {
        async move {
        Ok(0)
        }
    }
}
