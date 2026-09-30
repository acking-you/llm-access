//! Storage trait contracts: every `*Store` trait plus the `UsageEventSink`,
//! defining the read/write surface that backends (Postgres/DuckDB) implement
//! and that provider runtimes consume.

use async_trait::async_trait;

use super::{
    account_usage::{AdminAccountUsageSummary, AdminModelTokenPrice, UpsertAdminModelTokenPrice},
    anthropic_upstream::{
        AdminAnthropicUpstreamChannel, AdminAnthropicUpstreamChannelPatch,
        AdminAnthropicUpstreamChannelsPage, AdminAnthropicUpstreamModelsStatusUpdate,
        AdminAnthropicUpstreamProbeTarget, AdminAnthropicUpstreamTestStatusUpdate,
        AnthropicUpstreamChannelUsageDelta, NewAdminAnthropicUpstreamChannel,
        ProviderAnthropicUpstreamResolution, ProviderAnthropicUpstreamRoute,
    },
    codex_account::{
        apply_admin_codex_account_query, summarize_admin_accounts, AdminCodexAccount,
        AdminCodexAccountPageQuery, AdminCodexAccountPatch, AdminCodexAccountsPage,
        AdminCodexImportJobDetail, AdminCodexImportJobItemResult, AdminCodexImportJobSummary,
        CodexStatusRefreshTarget, NewAdminCodexAccount, NewAdminCodexImportJob,
    },
    codex_reset_credit::{
        CodexResetCreditClaimOutcome, CodexResetCreditClaimRequest, CodexResetCreditFinishOutcome,
        CodexResetCreditFinishRequest,
    },
    codex_status::CodexRateLimitStatus,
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
        AdminAccountContributionRequest, AdminAccountContributionRequestsPage,
        AdminReviewQueueAction, AdminReviewQueueQuery, AdminSponsorRequest,
        AdminSponsorRequestsPage, AdminTokenRequest, AdminTokenRequestsPage,
        NewPublicAccountContributionRequest, NewPublicSponsorRequest, NewPublicTokenRequest,
        PublicAccessKey, PublicAccountContribution, PublicSponsor, PublicUsageLookupKey,
    },
    routes::{
        AuthenticatedKey, CodexRouteResolveReport, KiroRouteResolveReport, ProviderCodexAuthUpdate,
        ProviderCodexRoute, ProviderKiroAuthUpdate, ProviderKiroRoute,
    },
    upstream_model_catalog::UpstreamModelCatalog,
    usage::{
        AdminLegacyKiroProxyMigration, KiroLatencyRankingQuery, KiroLatencyRankingSnapshot,
        ProxyTrafficQuery, ProxyTrafficSnapshot, UsageChartPoint, UsageEventPage, UsageEventQuery,
        UsageFilterOptions, UsageMetricsQuery, UsageMetricsSnapshot, UsageRollupApplyReport,
        UsageRollupBatch,
    },
};
use crate::{provider::ProviderType, usage::UsageEvent};

/// Admin queries for durable upstream-account usage and model prices.
#[async_trait]
pub trait AdminAccountUsageStore: Send + Sync {
    /// Load cumulative token and current-price cost details for one account.
    async fn get_admin_account_usage(
        &self,
        provider_type: ProviderType,
        account_name: &str,
    ) -> anyhow::Result<Option<AdminAccountUsageSummary>>;

    /// List configured model prices for both provider namespaces.
    async fn list_admin_model_token_prices(&self) -> anyhow::Result<Vec<AdminModelTokenPrice>>;

    /// Create or replace one exact provider/model price row.
    async fn upsert_admin_model_token_price(
        &self,
        price: UpsertAdminModelTokenPrice,
    ) -> anyhow::Result<AdminModelTokenPrice>;

    /// Delete one exact provider/model price row.
    async fn delete_admin_model_token_price(
        &self,
        provider_type: ProviderType,
        model: &str,
    ) -> anyhow::Result<bool>;
}

/// Durable ownership and replay contract for explicit Codex reset-credit use.
#[async_trait]
pub trait CodexResetCreditStore: Send + Sync {
    /// Atomically create, replay, reject, or lease one logical upstream action.
    async fn claim_codex_reset_credit_attempt(
        &self,
        request: CodexResetCreditClaimRequest,
    ) -> anyhow::Result<CodexResetCreditClaimOutcome>;

    /// Persist a result only while the supplied claim token still owns the row.
    async fn finish_codex_reset_credit_attempt(
        &self,
        request: CodexResetCreditFinishRequest,
    ) -> anyhow::Result<CodexResetCreditFinishOutcome>;
}

/// Admission retained through request processing and durable usage handoff.
pub trait UsageRequestLease: Send + Sync + std::fmt::Debug {
    /// Include completed payloads before waiting for the journal writer.
    fn account_payload_bytes(&self, bytes: usize);
}

/// Control-plane queries used by request handlers.
#[async_trait]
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
    async fn reserve_usage_request_wait(
        &self,
        body_bytes: usize,
    ) -> anyhow::Result<Option<std::sync::Arc<dyn UsageRequestLease>>> {
        self.reserve_usage_request(body_bytes)
    }

    /// Transfer request admission together with its terminal usage record.
    async fn apply_usage_rollup_reserved(
        &self,
        event: UsageEvent,
        _lease: Option<std::sync::Arc<dyn UsageRequestLease>>,
    ) -> anyhow::Result<()> {
        self.apply_usage_rollup_owned(event).await
    }
    /// Restore durable Codex identities before accepting mapped requests.
    async fn load_codex_session_snapshots(
        &self,
    ) -> anyhow::Result<Vec<super::CodexSessionSnapshot>>;

    /// Atomically replace the single API process's retained session snapshots.
    async fn save_codex_session_snapshots(
        &self,
        snapshots: &[super::CodexSessionSnapshot],
    ) -> anyhow::Result<()>;

    /// Authenticate a bearer secret by hashing it and loading the key state.
    async fn authenticate_bearer_secret(
        &self,
        secret: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>>;

    /// Increment usage counters for a key after a usage event is accepted.
    async fn apply_usage_rollup(&self, event: &UsageEvent) -> anyhow::Result<()>;

    /// Increment usage counters for one owned usage event.
    async fn apply_usage_rollup_owned(&self, event: UsageEvent) -> anyhow::Result<()> {
        self.apply_usage_rollup(&event).await
    }

    /// Record Codex image usage observed outside the normal usage journal.
    async fn record_codex_image_key_usage(
        &self,
        key_id: &str,
        usage_tokens: Option<u64>,
        used_at_ms: i64,
    ) -> anyhow::Result<()>;

    /// Increment direct Anthropic upstream channel counters observed on the
    /// hot path.
    async fn record_anthropic_upstream_channel_usage(
        &self,
        channel_name: &str,
        delta: AnthropicUpstreamChannelUsageDelta,
    ) -> anyhow::Result<()>;

    /// Persist the latest hot-path failure for one direct Anthropic upstream
    /// channel so admins can see why routing is skipping it.
    async fn record_anthropic_upstream_channel_error(
        &self,
        channel_name: &str,
        error: &str,
        occurred_at_ms: i64,
    ) -> anyhow::Result<()> {
        let _ = (channel_name, error, occurred_at_ms);
        Ok(())
    }
}

/// Global Kiro model-profile management.
#[async_trait]
pub trait AdminKiroModelStore: Send + Sync {
    /// List all persisted custom models and built-in overrides.
    async fn list_admin_kiro_model_profiles(&self) -> anyhow::Result<Vec<AdminKiroModelProfile>>;

    /// Create or replace one persisted model profile.
    async fn upsert_admin_kiro_model_profile(
        &self,
        profile: UpsertAdminKiroModelProfile,
    ) -> anyhow::Result<AdminKiroModelProfile>;

    /// Delete a custom model profile by public identifier.
    async fn delete_admin_kiro_model_profile(
        &self,
        model_id: &str,
    ) -> anyhow::Result<Option<AdminKiroModelProfile>>;
}

/// Persisted upstream model catalogs that seed provider model registries.
#[async_trait]
pub trait AdminModelCatalogStore: Send + Sync {
    /// Load the persisted catalog for one provider.
    async fn get_upstream_model_catalog(
        &self,
        provider_type: ProviderType,
    ) -> anyhow::Result<Option<UpstreamModelCatalog>>;

    /// Create or replace the persisted catalog for one provider.
    async fn put_upstream_model_catalog(
        &self,
        catalog: &UpstreamModelCatalog,
    ) -> anyhow::Result<()>;
}

/// Provider route/account resolution used by data-plane dispatch.
#[async_trait]
pub trait ProviderRouteStore: Send + Sync {
    /// Persist file ownership before exposing an upstream upload URL to the
    /// caller.
    async fn save_codex_file_owner(
        &self,
        _key_id: &str,
        _file_id: &str,
        _owner: &super::CodexFileOwner,
    ) -> anyhow::Result<()> {
        anyhow::bail!("file ownership store is unavailable")
    }

    /// Look up a file within the authenticated key's namespace.
    async fn get_codex_file_owner(
        &self,
        _key_id: &str,
        _file_id: &str,
    ) -> anyhow::Result<Option<super::CodexFileOwner>> {
        anyhow::bail!("file ownership store is unavailable")
    }

    /// Resolve the Codex account to use for an authenticated key.
    async fn resolve_codex_route(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderCodexRoute>>;

    /// Resolve all Codex account candidates for one authenticated key.
    async fn resolve_codex_route_candidates(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ProviderCodexRoute>> {
        Ok(self.resolve_codex_route(key).await?.into_iter().collect())
    }

    /// Resolve Codex candidates ordered for an optional upstream quota limit.
    /// Implementations that do not expose cached limit buckets retain their
    /// existing generic ordering through this compatibility default.
    async fn resolve_codex_route_candidates_for_limit(
        &self,
        key: &AuthenticatedKey,
        _limit_id: Option<&str>,
    ) -> anyhow::Result<Vec<ProviderCodexRoute>> {
        self.resolve_codex_route_candidates(key).await
    }

    /// Resolve Codex candidates plus candidate-load timing.
    async fn resolve_codex_route_report(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<CodexRouteResolveReport> {
        Ok(CodexRouteResolveReport::from_routes(self.resolve_codex_route_candidates(key).await?))
    }

    /// Resolve Codex candidates for an optional quota limit plus load timing.
    async fn resolve_codex_route_report_for_limit(
        &self,
        key: &AuthenticatedKey,
        limit_id: Option<&str>,
    ) -> anyhow::Result<CodexRouteResolveReport> {
        Ok(CodexRouteResolveReport::from_routes(
            self.resolve_codex_route_candidates_for_limit(key, limit_id)
                .await?,
        ))
    }

    /// Reload one active Codex account route by account name.
    async fn resolve_codex_account_route(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<ProviderCodexRoute>>;

    /// Resolve Cursor account candidates allowed by an authenticated key.
    async fn resolve_cursor_route_candidates(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ManagedAccountRoute>> {
        Ok(Vec::new())
    }

    /// Resolve the Kiro account to use for an authenticated key.
    async fn resolve_kiro_route(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderKiroRoute>>;

    /// Resolve all Kiro account candidates for one authenticated key.
    async fn resolve_kiro_route_candidates(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<KiroRouteResolveReport> {
        Ok(KiroRouteResolveReport::from_routes(
            self.resolve_kiro_route(key).await?.into_iter().collect(),
        ))
    }

    /// Resolve all direct Anthropic upstream candidates for one Kiro key.
    async fn resolve_anthropic_upstream_route_candidates(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ProviderAnthropicUpstreamRoute>> {
        Ok(Vec::new())
    }

    /// Resolve the key-level direct Anthropic pool mode and candidates from a
    /// single consistent request snapshot.
    async fn resolve_anthropic_upstream_resolution(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<ProviderAnthropicUpstreamResolution> {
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

    /// Resolve only the per-key direct Anthropic pool mode. This lets the
    /// data plane distinguish `disabled` from `only` with no usable channels.
    async fn resolve_anthropic_upstream_pool_mode(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<String> {
        Ok(super::default_anthropic_upstream_pool_mode())
    }

    /// Reload one active Kiro account route by account name.
    async fn resolve_kiro_account_route(
        &self,
        _account_name: &str,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        Ok(None)
    }

    /// Persist a refreshed Kiro credential snapshot.
    async fn save_kiro_auth_update(&self, update: ProviderKiroAuthUpdate) -> anyhow::Result<()>;

    /// Persist a refreshed Codex credential snapshot.
    async fn save_codex_auth_update(&self, update: ProviderCodexAuthUpdate) -> anyhow::Result<()>;

    /// Enable or disable automatic Codex auth refresh for one account.
    async fn set_codex_account_auto_refresh_enabled(
        &self,
        _account_name: &str,
        _enabled: bool,
        _updated_at_ms: i64,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Persist a hot-path Kiro account quota-exhausted marker.
    async fn mark_kiro_account_quota_exhausted(
        &self,
        _account_name: &str,
        _error_message: &str,
        _checked_at_ms: i64,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Persist a Kiro account status-cache update produced on the hot path.
    async fn save_kiro_status_cache_update(
        &self,
        _update: AdminKiroStatusCacheUpdate,
    ) -> anyhow::Result<()> {
        Ok(())
    }
}

/// Admin CRUD for managed Cursor OAuth accounts.
#[async_trait]
pub trait ManagedAccountStore: Send + Sync {
    /// List all Cursor accounts.
    async fn list_managed_accounts(&self) -> anyhow::Result<Vec<ManagedAccount>>;

    /// Get one Cursor account by its stable name.
    async fn get_managed_account(&self, name: &str) -> anyhow::Result<Option<ManagedAccount>>;

    /// Load secret credential material and its resolved proxy for an
    /// authenticated administrative upstream refresh.
    async fn get_managed_account_credential(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<ManagedAccountCredential>>;

    /// Create one Cursor account.
    async fn create_managed_account(
        &self,
        account: NewManagedAccount,
    ) -> anyhow::Result<ManagedAccount>;

    /// Patch one Cursor account.
    async fn patch_managed_account(
        &self,
        name: &str,
        patch: ManagedAccountPatch,
    ) -> anyhow::Result<Option<ManagedAccount>>;

    /// Delete one Cursor account.
    async fn delete_managed_account(&self, name: &str) -> anyhow::Result<Option<ManagedAccount>>;
}

/// Admin direct Anthropic upstream channel management queries used by the Kiro
/// gateway surface.
#[async_trait]
pub trait AdminAnthropicUpstreamStore: Send + Sync {
    /// List all direct Anthropic upstream channels.
    async fn list_admin_anthropic_upstream_channels(
        &self,
    ) -> anyhow::Result<Vec<AdminAnthropicUpstreamChannel>>;

    /// List one page of direct Anthropic upstream channels.
    async fn list_admin_anthropic_upstream_channels_page(
        &self,
        page: AdminPageRequest,
    ) -> anyhow::Result<AdminAnthropicUpstreamChannelsPage> {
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

    /// Create or replace one direct Anthropic upstream channel.
    async fn create_admin_anthropic_upstream_channel(
        &self,
        channel: NewAdminAnthropicUpstreamChannel,
    ) -> anyhow::Result<AdminAnthropicUpstreamChannel>;

    /// Patch one direct Anthropic upstream channel.
    async fn patch_admin_anthropic_upstream_channel(
        &self,
        name: &str,
        patch: AdminAnthropicUpstreamChannelPatch,
    ) -> anyhow::Result<Option<AdminAnthropicUpstreamChannel>>;

    /// Delete one direct Anthropic upstream channel.
    async fn delete_admin_anthropic_upstream_channel(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<AdminAnthropicUpstreamChannel>>;

    /// Load a direct Anthropic channel for an admin probe, including secret
    /// material. This must never be returned directly to frontend callers.
    async fn load_admin_anthropic_upstream_probe_target(
        &self,
        _name: &str,
    ) -> anyhow::Result<Option<AdminAnthropicUpstreamProbeTarget>> {
        Ok(None)
    }

    /// Persist latest `/models` refresh state.
    async fn save_admin_anthropic_upstream_models_status(
        &self,
        _name: &str,
        _update: AdminAnthropicUpstreamModelsStatusUpdate,
    ) -> anyhow::Result<Option<AdminAnthropicUpstreamChannel>> {
        Ok(None)
    }

    /// Persist latest `/messages` test state.
    async fn save_admin_anthropic_upstream_test_status(
        &self,
        _name: &str,
        _update: AdminAnthropicUpstreamTestStatusUpdate,
    ) -> anyhow::Result<Option<AdminAnthropicUpstreamChannel>> {
        Ok(None)
    }
}

/// Keyword moderation queries used by the request hot path (startup snapshot,
/// new ban records) and the admin review surface.
#[async_trait]
pub trait AdminModerationStore: Send + Sync {
    /// Load the compact runtime snapshot consumed by the in-memory gate:
    /// all keywords (with their categories), active banned session keys, and
    /// reviewed false-positive hits.
    async fn load_moderation_runtime_snapshot(&self) -> anyhow::Result<ModerationRuntimeSnapshot>;

    /// List all configured risk categories.
    async fn list_moderation_categories(&self) -> anyhow::Result<Vec<ModerationCategory>>;

    /// Insert categories in bulk, skipping ones whose code already exists.
    async fn add_moderation_categories(
        &self,
        categories: Vec<NewModerationCategory>,
    ) -> anyhow::Result<usize>;

    /// Delete one category by code. Returns the deleted category when found.
    /// Implementations should refuse deletion while keywords still reference
    /// it.
    async fn delete_moderation_category(
        &self,
        code: &str,
    ) -> anyhow::Result<Option<ModerationCategory>>;

    /// List all configured moderation keywords with their categories for
    /// runtime snapshots.
    async fn list_moderation_keywords(&self) -> anyhow::Result<Vec<ModerationKeyword>>;

    /// List a page of configured moderation keywords for the admin console.
    async fn list_moderation_keywords_page(
        &self,
        page: AdminPageRequest,
        query: &AdminModerationKeywordPageQuery,
    ) -> anyhow::Result<ModerationKeywordsPage>;

    /// Insert keywords in bulk, skipping ones that already exist.
    async fn add_moderation_keywords(
        &self,
        keywords: Vec<NewModerationKeyword>,
    ) -> anyhow::Result<ModerationKeywordImportOutcome>;

    /// Delete one keyword by id and release its unreviewed active bans. Returns
    /// the deleted keyword when found.
    async fn delete_moderation_keyword(&self, id: i64)
        -> anyhow::Result<Option<ModerationKeyword>>;

    /// List all configured allowlist phrases for runtime snapshots.
    async fn list_moderation_allowlist_keywords(
        &self,
    ) -> anyhow::Result<Vec<ModerationAllowlistKeyword>>;

    /// List a page of configured allowlist phrases for the admin console.
    async fn list_moderation_allowlist_keywords_page(
        &self,
        page: AdminPageRequest,
        query: &AdminModerationKeywordPageQuery,
    ) -> anyhow::Result<ModerationAllowlistKeywordsPage>;

    /// Insert allowlist phrases in bulk, skipping ones that already exist.
    async fn add_moderation_allowlist_keywords(
        &self,
        keywords: Vec<NewModerationAllowlistKeyword>,
    ) -> anyhow::Result<ModerationKeywordImportOutcome>;

    /// Delete one allowlist phrase by id.
    async fn delete_moderation_allowlist_keyword(
        &self,
        id: i64,
    ) -> anyhow::Result<Option<ModerationAllowlistKeyword>>;

    /// Persist one new banned session with its captured request payload.
    /// Returns `false` when the session key was already recorded.
    async fn record_moderation_banned_session(
        &self,
        record: NewModerationBannedSession,
    ) -> anyhow::Result<bool>;

    /// List one page of banned sessions for the admin console.
    async fn list_moderation_banned_sessions(
        &self,
        page: AdminPageRequest,
        query: &AdminModerationBannedSessionPageQuery,
    ) -> anyhow::Result<ModerationBannedSessionsPage>;

    /// Load one banned session including the captured request payload.
    async fn get_moderation_banned_session(
        &self,
        id: i64,
    ) -> anyhow::Result<Option<ModerationBannedSessionDetail>>;

    /// Set the review status (`banned`/`unbanned`) for one session record.
    /// Returns the updated card when found.
    async fn set_moderation_banned_session_status(
        &self,
        id: i64,
        status: &str,
        review_note: Option<&str>,
        reviewed_at_ms: i64,
    ) -> anyhow::Result<Option<ModerationBannedSession>>;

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
    async fn review_moderation_content_group(
        &self,
        content_group_key: &str,
        status: &str,
        review_note: Option<&str>,
        reviewed_at_ms: i64,
        exclude_session_id: Option<i64>,
    ) -> anyhow::Result<u64> {
        let _ = (content_group_key, status, review_note, reviewed_at_ms, exclude_session_id);
        Ok(0)
    }
}

/// Public read-only queries used by unauthenticated public endpoints.
#[async_trait]
pub trait PublicAccessStore: Send + Sync {
    /// Current auth-cache TTL in seconds.
    async fn auth_cache_ttl_seconds(&self) -> anyhow::Result<u64>;

    /// Active, public-visible LLM gateway keys.
    async fn list_public_access_keys(&self) -> anyhow::Result<Vec<PublicAccessKey>>;
}

/// Public read-only community queries used by unauthenticated compatibility
/// endpoints.
#[async_trait]
pub trait PublicCommunityStore: Send + Sync {
    /// Approved account contribution cards.
    async fn list_public_account_contributions(
        &self,
        limit: usize,
    ) -> anyhow::Result<Vec<PublicAccountContribution>>;

    /// Approved sponsor cards.
    async fn list_public_sponsors(&self, limit: usize) -> anyhow::Result<Vec<PublicSponsor>>;
}

/// Public usage lookup queries used by unauthenticated public endpoints.
#[async_trait]
pub trait PublicUsageStore: Send + Sync {
    /// Load one key by its presented plaintext secret for public usage lookup.
    async fn get_public_usage_key_by_secret(
        &self,
        secret: &str,
    ) -> anyhow::Result<Option<PublicUsageLookupKey>>;
}

/// Analytics queries over settled usage events.
#[async_trait]
pub trait UsageAnalyticsStore: Send + Sync {
    /// List settled usage events.
    async fn list_usage_events(&self, query: UsageEventQuery) -> anyhow::Result<UsageEventPage>;

    /// Load one settled usage event.
    async fn get_usage_event(&self, event_id: &str) -> anyhow::Result<Option<UsageEvent>>;

    /// Return chart buckets for one key.
    async fn usage_chart_points(
        &self,
        key_id: &str,
        start_ms: i64,
        bucket_ms: i64,
        bucket_count: usize,
    ) -> anyhow::Result<Vec<UsageChartPoint>>;

    /// Return distinct model/account/endpoint values for filter autocomplete
    /// within the current usage query scope.
    async fn list_usage_filter_options(
        &self,
        query: UsageEventQuery,
    ) -> anyhow::Result<UsageFilterOptions>;

    /// Return one recent operational monitoring snapshot.
    async fn usage_metrics_snapshot(
        &self,
        query: UsageMetricsQuery,
    ) -> anyhow::Result<UsageMetricsSnapshot>;

    /// Return one proxy traffic snapshot.
    async fn proxy_traffic_snapshot(
        &self,
        query: ProxyTrafficQuery,
    ) -> anyhow::Result<ProxyTrafficSnapshot>;

    /// Return the compact Kiro latency snapshot used by API-side routing.
    async fn kiro_latency_ranking_snapshot(
        &self,
        _query: KiroLatencyRankingQuery,
    ) -> anyhow::Result<KiroLatencyRankingSnapshot> {
        Ok(KiroLatencyRankingSnapshot::default())
    }
}

/// Public write queries used by unauthenticated public endpoints.
#[async_trait]
pub trait PublicSubmissionStore: Send + Sync {
    /// Persist one public token request.
    async fn create_public_token_request(
        &self,
        request: NewPublicTokenRequest,
    ) -> anyhow::Result<()>;

    /// Persist one public account contribution request.
    async fn create_public_account_contribution_request(
        &self,
        request: NewPublicAccountContributionRequest,
    ) -> anyhow::Result<()>;

    /// Return whether the proposed account contribution name conflicts with an
    /// existing account or live contribution request.
    async fn public_account_contribution_name_exists(
        &self,
        account_name: &str,
    ) -> anyhow::Result<bool>;

    /// Persist one public sponsor request.
    async fn create_public_sponsor_request(
        &self,
        request: NewPublicSponsorRequest,
    ) -> anyhow::Result<()>;

    /// Persist the payment-email result for one public sponsor request.
    async fn record_public_sponsor_payment_email_result(
        &self,
        request_id: &str,
        sent_at_ms: Option<i64>,
        failure_reason: Option<String>,
    ) -> anyhow::Result<()>;
}

/// Admin runtime config queries used by the standalone frontend surface.
#[async_trait]
pub trait AdminConfigStore: Send + Sync {
    /// Load the current runtime config, or the built-in defaults if no row has
    /// been imported yet.
    async fn get_admin_runtime_config(&self) -> anyhow::Result<AdminRuntimeConfig>;

    /// Persist a full runtime config row and return the stored view.
    async fn update_admin_runtime_config(
        &self,
        config: AdminRuntimeConfig,
    ) -> anyhow::Result<AdminRuntimeConfig>;

    /// Bootstrap an unconfigured collector from Codex account proxy bindings
    /// when an active Codex key enables injection. Only currently available
    /// node-scoped proxy IDs may be included. Preserve existing operator
    /// settings.
    async fn bootstrap_codex_turn_state_proxy_group(
        &self,
        _available_proxy_ids: &[String],
    ) -> anyhow::Result<bool> {
        Ok(false)
    }
}

/// Admin key management queries used by the current frontend.
#[async_trait]
pub trait AdminKeyStore: Send + Sync {
    /// List all managed keys.
    async fn list_admin_keys(&self) -> anyhow::Result<Vec<AdminKey>>;

    /// Load one managed key by id.
    async fn get_admin_key(&self, key_id: &str) -> anyhow::Result<Option<AdminKey>>;

    /// List one page of managed keys, optionally scoped to one provider.
    async fn list_admin_keys_page(
        &self,
        provider_type: Option<&str>,
        page: AdminPageRequest,
    ) -> anyhow::Result<AdminKeysPage>;

    /// List one filtered page of managed keys.
    async fn list_admin_keys_filtered_page(
        &self,
        provider_type: Option<&str>,
        query: &AdminKeyPageQuery,
        page: AdminPageRequest,
    ) -> anyhow::Result<AdminKeysPage> {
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

    /// Find one key that references an account group.
    async fn find_admin_key_referencing_account_group(
        &self,
        provider_type: &str,
        group_id: &str,
    ) -> anyhow::Result<Option<AdminKey>>;

    /// Create one managed key.
    async fn create_admin_key(&self, key: NewAdminKey) -> anyhow::Result<AdminKey>;

    /// Patch one managed key by id.
    async fn patch_admin_key(
        &self,
        key_id: &str,
        patch: AdminKeyPatch,
    ) -> anyhow::Result<Option<AdminKey>>;

    /// Delete one managed key by id and return the removed row.
    async fn delete_admin_key(&self, key_id: &str) -> anyhow::Result<Option<AdminKey>>;
}

/// Admin account-group management queries used by the current frontend.
#[async_trait]
pub trait AdminAccountGroupStore: Send + Sync {
    /// List all account groups for one provider.
    async fn list_admin_account_groups(
        &self,
        provider_type: &str,
    ) -> anyhow::Result<Vec<AdminAccountGroup>>;

    /// List one page of account groups for one provider.
    async fn list_admin_account_groups_page(
        &self,
        provider_type: &str,
        page: AdminPageRequest,
    ) -> anyhow::Result<AdminAccountGroupsPage> {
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

    /// List lightweight account-group selector options for one provider.
    async fn list_admin_account_group_options(
        &self,
        provider_type: &str,
    ) -> anyhow::Result<Vec<AdminAccountGroupOption>> {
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

    /// Create one account group.
    async fn create_admin_account_group(
        &self,
        group: NewAdminAccountGroup,
    ) -> anyhow::Result<AdminAccountGroup>;

    /// Patch one account group by id.
    async fn patch_admin_account_group(
        &self,
        group_id: &str,
        patch: AdminAccountGroupPatch,
    ) -> anyhow::Result<Option<AdminAccountGroup>>;

    /// Delete one account group by id and return the removed row.
    async fn delete_admin_account_group(
        &self,
        group_id: &str,
    ) -> anyhow::Result<Option<AdminAccountGroup>>;
}

/// Admin reusable proxy configuration queries used by the current frontend.
#[async_trait]
pub trait AdminProxyStore: Send + Sync {
    /// List all proxy configs.
    async fn list_admin_proxy_configs(&self) -> anyhow::Result<Vec<AdminProxyConfig>>;

    /// Load one proxy config by id.
    async fn get_admin_proxy_config(
        &self,
        proxy_id: &str,
    ) -> anyhow::Result<Option<AdminProxyConfig>>;

    /// Create one proxy config.
    async fn create_admin_proxy_config(
        &self,
        proxy: NewAdminProxyConfig,
    ) -> anyhow::Result<AdminProxyConfig>;

    /// Patch one proxy config by id.
    async fn patch_admin_proxy_config(
        &self,
        proxy_id: &str,
        patch: AdminProxyConfigPatch,
    ) -> anyhow::Result<Option<AdminProxyConfig>>;

    /// Persist the latest endpoint connectivity check for this node scope.
    async fn record_admin_proxy_endpoint_check(
        &self,
        _update: AdminProxyEndpointCheckUpdate,
    ) -> anyhow::Result<Option<AdminProxyConfig>> {
        anyhow::bail!("proxy endpoint checks are not supported by this store")
    }

    /// Persist the latest manually refreshed traffic snapshot for one proxy
    /// config.
    async fn record_admin_proxy_traffic_snapshot(
        &self,
        _proxy_id: &str,
        _snapshot: AdminProxyTrafficSnapshot,
    ) -> anyhow::Result<Option<AdminProxyConfig>> {
        anyhow::bail!("proxy traffic snapshots are not supported by this store")
    }

    /// Delete one proxy config by id and return the removed row.
    async fn delete_admin_proxy_config(
        &self,
        proxy_id: &str,
    ) -> anyhow::Result<Option<AdminProxyConfig>>;

    /// Reset the current node-local override for one proxy config.
    async fn reset_admin_proxy_config_override(
        &self,
        _proxy_id: &str,
    ) -> anyhow::Result<Option<AdminProxyConfig>> {
        anyhow::bail!("proxy config overrides are not supported by this store")
    }

    /// List effective provider-level proxy bindings.
    async fn list_admin_proxy_bindings(&self) -> anyhow::Result<Vec<AdminProxyBinding>>;

    /// Update or clear one provider-level proxy binding.
    async fn update_admin_proxy_binding(
        &self,
        provider_type: &str,
        proxy_config_id: Option<String>,
    ) -> anyhow::Result<AdminProxyBinding>;

    /// Import legacy embedded Kiro proxy fields into shared proxy configs.
    async fn import_legacy_kiro_proxy_configs(
        &self,
    ) -> anyhow::Result<AdminLegacyKiroProxyMigration>;
}

/// Admin Codex account management queries used by the current frontend.
#[async_trait]
pub trait AdminCodexAccountStore: Send + Sync {
    /// List all imported Codex accounts.
    async fn list_admin_codex_accounts(&self) -> anyhow::Result<Vec<AdminCodexAccount>>;

    /// List one page of imported Codex accounts.
    async fn list_admin_codex_accounts_page(
        &self,
        page: AdminPageRequest,
    ) -> anyhow::Result<AdminCodexAccountsPage>;

    /// List one filtered page of imported Codex accounts.
    async fn list_admin_codex_accounts_filtered_page(
        &self,
        query: &AdminCodexAccountPageQuery,
        page: AdminPageRequest,
    ) -> anyhow::Result<AdminCodexAccountsPage> {
        let mut accounts = self.list_admin_codex_accounts().await?;
        let summary = summarize_admin_accounts(&accounts);
        apply_admin_codex_account_query(&mut accounts, query);
        let total = accounts.len();
        let start = page.offset.min(total);
        let end = start.saturating_add(page.limit).min(total);
        let accounts = accounts[start..end].to_vec();
        let page_len = accounts.len();
        Ok(AdminCodexAccountsPage {
            has_more: page.has_more(page_len, total),
            accounts,
            summary,
            total,
            limit: page.limit,
            offset: page.offset,
        })
    }

    /// List the minimal Codex account fields needed by background status
    /// refresh.
    async fn list_codex_status_refresh_targets(
        &self,
    ) -> anyhow::Result<Vec<CodexStatusRefreshTarget>>;

    /// Get one imported Codex account by name.
    async fn get_admin_codex_account(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<AdminCodexAccount>>;

    /// Resolve one existing Codex account name by upstream principal identity
    /// derived from auth JWT claims.
    async fn find_admin_codex_account_name_by_principal_id(
        &self,
        principal_id: &str,
    ) -> anyhow::Result<Option<String>>;

    /// Import one Codex account.
    async fn create_admin_codex_account(
        &self,
        account: NewAdminCodexAccount,
    ) -> anyhow::Result<AdminCodexAccount>;

    /// Patch one Codex account.
    async fn patch_admin_codex_account(
        &self,
        name: &str,
        patch: AdminCodexAccountPatch,
    ) -> anyhow::Result<Option<AdminCodexAccount>>;

    /// Delete one Codex account.
    async fn delete_admin_codex_account(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<AdminCodexAccount>>;

    /// Mark one Codex account as refreshed and return its latest summary.
    async fn refresh_admin_codex_account(
        &self,
        name: &str,
        refreshed_at_ms: i64,
    ) -> anyhow::Result<Option<AdminCodexAccount>>;

    /// Resolve a single Codex account as a provider route for admin refreshes.
    async fn resolve_admin_codex_account_route(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<ProviderCodexRoute>>;

    /// Persist one new Codex batch import job and its queued items.
    async fn create_admin_codex_import_job(
        &self,
        job: NewAdminCodexImportJob,
    ) -> anyhow::Result<AdminCodexImportJobDetail>;

    /// List recent Codex batch import jobs ordered newest first.
    async fn list_admin_codex_import_jobs(
        &self,
        limit: usize,
    ) -> anyhow::Result<Vec<AdminCodexImportJobSummary>>;

    /// Load one Codex batch import job with all item states.
    async fn get_admin_codex_import_job(
        &self,
        job_id: &str,
    ) -> anyhow::Result<Option<AdminCodexImportJobDetail>>;

    /// Mark one batch job as actively running.
    async fn mark_admin_codex_import_job_running(
        &self,
        job_id: &str,
        updated_at_ms: i64,
    ) -> anyhow::Result<()>;

    /// Mark one batch item as actively running.
    async fn mark_admin_codex_import_job_item_running(
        &self,
        job_id: &str,
        item_index: usize,
        updated_at_ms: i64,
    ) -> anyhow::Result<()>;

    /// Complete one batch item and roll up job counters.
    async fn complete_admin_codex_import_job_item(
        &self,
        job_id: &str,
        result: AdminCodexImportJobItemResult,
    ) -> anyhow::Result<Option<AdminCodexImportJobSummary>>;

    /// Mark one batch job as failed before all items could complete.
    async fn fail_admin_codex_import_job(
        &self,
        job_id: &str,
        error_message: &str,
        finished_at_ms: i64,
    ) -> anyhow::Result<()>;
}

/// Admin Kiro account management queries used by the current frontend.
#[async_trait]
pub trait AdminKiroAccountStore: Send + Sync {
    /// List all persisted Kiro accounts with cached status information.
    async fn list_admin_kiro_accounts(&self) -> anyhow::Result<Vec<AdminKiroAccount>>;

    /// List one page of persisted Kiro accounts.
    async fn list_admin_kiro_accounts_page(
        &self,
        page: AdminPageRequest,
    ) -> anyhow::Result<AdminKiroAccountsPage>;

    /// List one page of persisted Kiro accounts, optionally filtered by
    /// account-name prefix, free-text query, or actionable issue kind.
    async fn list_admin_kiro_accounts_filtered_page(
        &self,
        query: &AdminKiroAccountPageQuery,
        page: AdminPageRequest,
    ) -> anyhow::Result<AdminKiroAccountsPage>;

    /// List the minimal Kiro account fields needed by background status
    /// refresh.
    async fn list_kiro_status_refresh_targets(
        &self,
    ) -> anyhow::Result<Vec<KiroStatusRefreshTarget>>;

    /// Create or replace one Kiro account.
    async fn create_admin_kiro_account(
        &self,
        account: NewAdminKiroAccount,
    ) -> anyhow::Result<AdminKiroAccount>;

    /// Patch one Kiro account.
    async fn patch_admin_kiro_account(
        &self,
        name: &str,
        patch: AdminKiroAccountPatch,
    ) -> anyhow::Result<Option<AdminKiroAccount>>;

    /// Delete one Kiro account.
    async fn delete_admin_kiro_account(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<AdminKiroAccount>>;

    /// Return the cached Kiro balance for one account.
    async fn get_admin_kiro_balance(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<AdminKiroBalanceView>>;

    /// Resolve a single Kiro account as a provider route for admin refreshes.
    async fn resolve_admin_kiro_account_route(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<ProviderKiroRoute>>;

    /// Persist one Kiro status-cache update.
    async fn save_admin_kiro_status_cache(
        &self,
        update: AdminKiroStatusCacheUpdate,
    ) -> anyhow::Result<()>;
}

/// Admin review queue queries used by the current frontend.
#[async_trait]
pub trait AdminReviewQueueStore: Send + Sync {
    /// Load one token request.
    async fn get_admin_token_request(
        &self,
        request_id: &str,
    ) -> anyhow::Result<Option<AdminTokenRequest>>;

    /// List token requests.
    async fn list_admin_token_requests(
        &self,
        query: AdminReviewQueueQuery,
    ) -> anyhow::Result<AdminTokenRequestsPage>;

    /// Load one account contribution request.
    async fn get_admin_account_contribution_request(
        &self,
        request_id: &str,
    ) -> anyhow::Result<Option<AdminAccountContributionRequest>>;

    /// List account contribution requests.
    async fn list_admin_account_contribution_requests(
        &self,
        query: AdminReviewQueueQuery,
    ) -> anyhow::Result<AdminAccountContributionRequestsPage>;

    /// Load one sponsor request.
    async fn get_admin_sponsor_request(
        &self,
        request_id: &str,
    ) -> anyhow::Result<Option<AdminSponsorRequest>>;

    /// List sponsor requests.
    async fn list_admin_sponsor_requests(
        &self,
        query: AdminReviewQueueQuery,
    ) -> anyhow::Result<AdminSponsorRequestsPage>;

    /// Issue a token request and create the key when needed.
    async fn issue_admin_token_request(
        &self,
        request_id: &str,
        key: Option<NewAdminKey>,
        action: AdminReviewQueueAction,
    ) -> anyhow::Result<Option<AdminTokenRequest>>;

    /// Reject a token request and disable any partially issued key.
    async fn reject_admin_token_request(
        &self,
        request_id: &str,
        action: AdminReviewQueueAction,
    ) -> anyhow::Result<Option<AdminTokenRequest>>;

    /// Issue an account contribution request and create account, group, and key
    /// records when needed.
    async fn issue_admin_account_contribution_request(
        &self,
        request_id: &str,
        account: Option<NewAdminCodexAccount>,
        account_group: Option<NewAdminAccountGroup>,
        key: Option<NewAdminKey>,
        action: AdminReviewQueueAction,
    ) -> anyhow::Result<Option<AdminAccountContributionRequest>>;

    /// Mark an account contribution request as validated after a successful
    /// Codex auth refresh check.
    async fn validate_admin_account_contribution_request(
        &self,
        request_id: &str,
        account_id: Option<String>,
        id_token: String,
        access_token: String,
        refresh_token: String,
        action: AdminReviewQueueAction,
    ) -> anyhow::Result<Option<AdminAccountContributionRequest>>;

    /// Mark an account contribution request as failed after validation rejects
    /// the supplied auth.
    async fn fail_admin_account_contribution_request(
        &self,
        request_id: &str,
        failure_reason: String,
        action: AdminReviewQueueAction,
    ) -> anyhow::Result<Option<AdminAccountContributionRequest>>;

    /// Reject an account contribution request and disable/remove partial
    /// records.
    async fn reject_admin_account_contribution_request(
        &self,
        request_id: &str,
        action: AdminReviewQueueAction,
    ) -> anyhow::Result<Option<AdminAccountContributionRequest>>;

    /// Approve one sponsor request.
    async fn approve_admin_sponsor_request(
        &self,
        request_id: &str,
        action: AdminReviewQueueAction,
    ) -> anyhow::Result<Option<AdminSponsorRequest>>;

    /// Delete one sponsor request from admin review/history.
    async fn delete_admin_sponsor_request(&self, request_id: &str) -> anyhow::Result<bool>;
}

/// Public read-only queries for compatibility status endpoints.
#[async_trait]
pub trait PublicStatusStore: Send + Sync {
    /// Current cached Codex public rate-limit status.
    async fn codex_rate_limit_status(&self) -> anyhow::Result<CodexRateLimitStatus>;

    /// Persist a refreshed Codex public rate-limit snapshot.
    async fn save_codex_rate_limit_status(
        &self,
        _snapshot: CodexRateLimitStatus,
    ) -> anyhow::Result<()> {
        Ok(())
    }
}

/// Analytics sink used by provider runtimes.
#[async_trait]
pub trait UsageEventSink: Send + Sync {
    /// Persist diagnostics and their recovery delta in one journal commit.
    /// Non-journal sinks retain their existing event-only behavior.
    async fn append_accounted_usage_events(
        &self,
        events: &[UsageEvent],
        _rollup: &UsageRollupBatch,
    ) -> anyhow::Result<()> {
        self.append_usage_events(events).await
    }

    /// Persist a batch of usage events.
    async fn append_usage_events(&self, events: &[UsageEvent]) -> anyhow::Result<()>;

    /// Persist one usage event.
    async fn append_usage_event(&self, event: &UsageEvent) -> anyhow::Result<()> {
        self.append_usage_events(std::slice::from_ref(event)).await
    }

    /// Persist an owned batch of usage events.
    async fn append_usage_events_owned(&self, events: Vec<UsageEvent>) -> anyhow::Result<()> {
        self.append_usage_events(&events).await
    }
}

/// Idempotent control-plane usage rollup sink used by the billing/quota path.
#[async_trait]
pub trait UsageRollupBatchSink: Send + Sync {
    /// Apply durable rollup batches exactly once by `batch_id`.
    async fn apply_usage_rollup_batches(
        &self,
        batches: &[UsageRollupBatch],
    ) -> anyhow::Result<UsageRollupApplyReport>;

    /// Prune idempotency markers older than the guaranteed replay horizon.
    async fn prune_usage_rollup_batch_markers(
        &self,
        _applied_before_ms: i64,
    ) -> anyhow::Result<u64> {
        Ok(0)
    }
}
