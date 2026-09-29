//! Runtime startup validation for the standalone LLM access service.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::PathBuf,
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};

use anyhow::{anyhow, Context};
use async_trait::async_trait;
#[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
use llm_access_core::store::{
    AdminKey, AdminKeyPatch, AdminKeysPage, AdminPageRequest, AuthenticatedKey, NewAdminKey,
    PublicAccessKey, PublicUsageLookupKey,
};
use llm_access_core::{
    provider::ProviderType,
    store::{
        AdminAccountGroupStore, AdminAccountUsageStore, AdminAnthropicUpstreamStore,
        AdminCodexAccountStore, AdminConfigStore, AdminKeyStore, AdminKiroAccountStore,
        AdminKiroModelStore, AdminModelCatalogStore, AdminModerationStore, AdminProxyStore,
        AdminReviewQueueStore, AdminRuntimeConfig, CodexResetCreditStore, ControlStore,
        EmptyAdminAccountGroupStore, EmptyAdminAccountUsageStore, EmptyAdminAnthropicUpstreamStore,
        EmptyAdminCodexAccountStore, EmptyAdminConfigStore, EmptyAdminKeyStore,
        EmptyAdminKiroAccountStore, EmptyAdminKiroModelStore, EmptyAdminModelCatalogStore,
        EmptyAdminModerationStore, EmptyAdminProxyStore, EmptyAdminReviewQueueStore,
        EmptyCodexResetCreditStore, EmptyProviderRouteStore, EmptyPublicAccessStore,
        EmptyPublicCommunityStore, EmptyPublicStatusStore, EmptyPublicSubmissionStore,
        EmptyPublicUsageStore, KeyUsageRollupDelta, ProviderRouteStore, PublicAccessStore,
        PublicCommunityStore, PublicStatusStore, PublicSubmissionStore, PublicUsageStore,
        UsageEventSink, UsageRollupBatch, UsageRollupBatchSink, UsageRollupDigestMismatch,
        DEFAULT_CODEX_CLIENT_VERSION,
    },
    usage::UsageEvent,
};
use llm_access_store::{
    local_dispatch_cache::{DispatchCacheConfig, LocalDispatchCache},
    postgres::{PostgresControlRepository, PostgresDispatchSource, ProxyConfigScope},
};
use tokio::{
    sync::{mpsc, watch, Mutex},
    task::JoinHandle,
    time,
};

use crate::{
    config::{resolve_request_cache_config, StorageConfig},
    geoip::GeoIpResolver,
    kiro_latency::KiroLatencyRanker,
    rollup_backlog::UsageRollupBacklog,
    usage_journal::JournalUsageEventSink,
};

const USAGE_EVENT_ROLLUP_MAX_ATTEMPTS: usize = 3;
const USAGE_EVENT_ROLLUP_RETRY_BACKOFF_MULTIPLIER: u32 = 3;
const USAGE_ROLLUP_BATCH_MARKER_RETENTION: Duration = Duration::from_secs(90 * 24 * 60 * 60);
const USAGE_ROLLUP_BATCH_MARKER_PRUNE_INTERVAL: Duration = Duration::from_secs(60 * 60);
const USAGE_EVENT_LOG_SAMPLE_LIMIT: usize = 8;

/// Runtime dependencies shared by provider routes.
#[derive(Clone)]
pub struct LlmAccessRuntime {
    pub(crate) oauth_repository: Option<Arc<PostgresControlRepository>>,
    control_store: Arc<dyn ControlStore>,
    codex_reset_credit_store: Arc<dyn CodexResetCreditStore>,
    cluster_state: Option<Arc<crate::cluster::ClusterRuntimeState>>,
    geoip: GeoIpResolver,
    provider_route_store: Arc<dyn ProviderRouteStore>,
    admin_config_store: Arc<dyn AdminConfigStore>,
    admin_key_store: Arc<dyn AdminKeyStore>,
    admin_account_group_store: Arc<dyn AdminAccountGroupStore>,
    admin_account_usage_store: Arc<dyn AdminAccountUsageStore>,
    admin_proxy_store: Arc<dyn AdminProxyStore>,
    admin_codex_account_store: Arc<dyn AdminCodexAccountStore>,
    admin_kiro_account_store: Arc<dyn AdminKiroAccountStore>,
    admin_kiro_model_store: Arc<dyn AdminKiroModelStore>,
    kiro_model_registry: Arc<crate::kiro_models::KiroModelRegistry>,
    admin_model_catalog_store: Arc<dyn AdminModelCatalogStore>,
    admin_anthropic_upstream_store: Arc<dyn AdminAnthropicUpstreamStore>,
    admin_moderation_store: Arc<dyn AdminModerationStore>,
    admin_review_queue_store: Arc<dyn AdminReviewQueueStore>,
    public_access_store: Arc<dyn PublicAccessStore>,
    public_community_store: Arc<dyn PublicCommunityStore>,
    public_usage_store: Arc<dyn PublicUsageStore>,
    public_submission_store: Arc<dyn PublicSubmissionStore>,
    public_status_store: Arc<dyn PublicStatusStore>,
    email_notifier: Option<Arc<crate::email::EmailNotifier>>,
    kiro_latency_ranker: Arc<KiroLatencyRanker>,
    codex_image_log_config: llm_access_codex_image::logging::ImageLogConfig,
    codex_client_version: String,
    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    usage_journal_sink: Option<Arc<JournalUsageEventSink>>,
    usage_journal_dir: Option<PathBuf>,
    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    usage_event_flusher: Option<Arc<UsageEventFlusherHandle>>,
}

/// Runtime dependency bundle used to keep construction explicit as the
/// standalone service grows.
struct LlmAccessStores {
    control_store: Arc<dyn ControlStore>,
    codex_reset_credit_store: Arc<dyn CodexResetCreditStore>,
    cluster_state: Option<Arc<crate::cluster::ClusterRuntimeState>>,
    geoip: GeoIpResolver,
    provider_route_store: Arc<dyn ProviderRouteStore>,
    admin_config_store: Arc<dyn AdminConfigStore>,
    admin_key_store: Arc<dyn AdminKeyStore>,
    admin_account_group_store: Arc<dyn AdminAccountGroupStore>,
    admin_account_usage_store: Arc<dyn AdminAccountUsageStore>,
    admin_proxy_store: Arc<dyn AdminProxyStore>,
    admin_codex_account_store: Arc<dyn AdminCodexAccountStore>,
    admin_kiro_account_store: Arc<dyn AdminKiroAccountStore>,
    admin_kiro_model_store: Arc<dyn AdminKiroModelStore>,
    kiro_model_registry: Arc<crate::kiro_models::KiroModelRegistry>,
    admin_model_catalog_store: Arc<dyn AdminModelCatalogStore>,
    admin_anthropic_upstream_store: Arc<dyn AdminAnthropicUpstreamStore>,
    admin_moderation_store: Arc<dyn AdminModerationStore>,
    admin_review_queue_store: Arc<dyn AdminReviewQueueStore>,
    public_access_store: Arc<dyn PublicAccessStore>,
    public_community_store: Arc<dyn PublicCommunityStore>,
    public_usage_store: Arc<dyn PublicUsageStore>,
    public_submission_store: Arc<dyn PublicSubmissionStore>,
    public_status_store: Arc<dyn PublicStatusStore>,
    email_notifier: Option<Arc<crate::email::EmailNotifier>>,
    kiro_latency_ranker: Arc<KiroLatencyRanker>,
    codex_image_log_config: llm_access_codex_image::logging::ImageLogConfig,
    codex_client_version: String,
    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    usage_journal_sink: Option<Arc<JournalUsageEventSink>>,
    usage_journal_dir: Option<PathBuf>,
    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    usage_event_flusher: Option<Arc<UsageEventFlusherHandle>>,
}

#[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
trait RuntimeRepository:
    ControlStore
    + CodexResetCreditStore
    + ProviderRouteStore
    + AdminConfigStore
    + AdminKeyStore
    + AdminAccountGroupStore
    + AdminAccountUsageStore
    + AdminProxyStore
    + AdminCodexAccountStore
    + AdminKiroAccountStore
    + AdminKiroModelStore
    + AdminModelCatalogStore
    + AdminAnthropicUpstreamStore
    + AdminModerationStore
    + AdminReviewQueueStore
    + PublicAccessStore
    + PublicCommunityStore
    + PublicUsageStore
    + PublicSubmissionStore
    + PublicStatusStore
    + UsageRollupBatchSink
    + Send
    + Sync
{
}

#[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
impl<T> RuntimeRepository for T where
    T: ControlStore
        + CodexResetCreditStore
        + ProviderRouteStore
        + AdminConfigStore
        + AdminKeyStore
        + AdminAccountGroupStore
        + AdminAccountUsageStore
        + AdminProxyStore
        + AdminCodexAccountStore
        + AdminKiroAccountStore
        + AdminKiroModelStore
        + AdminModelCatalogStore
        + AdminAnthropicUpstreamStore
        + AdminModerationStore
        + AdminReviewQueueStore
        + PublicAccessStore
        + PublicCommunityStore
        + PublicUsageStore
        + PublicSubmissionStore
        + PublicStatusStore
        + UsageRollupBatchSink
        + Send
        + Sync
{
}

#[cfg(not(any(feature = "duckdb-runtime", feature = "duckdb-bundled")))]
trait RuntimeRepository:
    ControlStore
    + CodexResetCreditStore
    + ProviderRouteStore
    + AdminConfigStore
    + AdminKeyStore
    + AdminAccountGroupStore
    + AdminAccountUsageStore
    + AdminProxyStore
    + AdminCodexAccountStore
    + AdminKiroAccountStore
    + AdminKiroModelStore
    + AdminModelCatalogStore
    + AdminAnthropicUpstreamStore
    + AdminModerationStore
    + AdminReviewQueueStore
    + PublicAccessStore
    + PublicCommunityStore
    + PublicUsageStore
    + PublicSubmissionStore
    + PublicStatusStore
    + Send
    + Sync
{
}

#[cfg(not(any(feature = "duckdb-runtime", feature = "duckdb-bundled")))]
impl<T> RuntimeRepository for T where
    T: ControlStore
        + CodexResetCreditStore
        + ProviderRouteStore
        + AdminConfigStore
        + AdminKeyStore
        + AdminAccountGroupStore
        + AdminAccountUsageStore
        + AdminProxyStore
        + AdminCodexAccountStore
        + AdminKiroAccountStore
        + AdminKiroModelStore
        + AdminModelCatalogStore
        + AdminAnthropicUpstreamStore
        + AdminModerationStore
        + AdminReviewQueueStore
        + PublicAccessStore
        + PublicCommunityStore
        + PublicUsageStore
        + PublicSubmissionStore
        + PublicStatusStore
        + Send
        + Sync
{
}

fn default_codex_image_log_config(
    log_dir: PathBuf,
) -> llm_access_codex_image::logging::ImageLogConfig {
    llm_access_codex_image::logging::ImageLogConfig {
        log_dir,
        max_file_bytes: llm_access_core::store::DEFAULT_USAGE_JOURNAL_MAX_FILE_BYTES,
        max_file_age_ms: llm_access_core::store::DEFAULT_USAGE_JOURNAL_MAX_FILE_AGE_MS,
        max_files: usize::try_from(llm_access_core::store::DEFAULT_USAGE_JOURNAL_MAX_FILES)
            .unwrap_or(usize::MAX),
    }
}

/// Build the integrated Codex image gateway's log config from runtime settings.
///
/// `log_dir` defaults to `state_root/codex-image-logs`, the same relative path
/// the standalone binary uses. `ImageLogWriter` rotation is process-local (no
/// cross-process file lock), so the integrated and standalone gateways must not
/// point at the same directory on the same host — give each a distinct
/// `state_root` (or `--image-log-dir`) when both run together. This log is
/// separate from the usage journal, which lives in its own directory.
fn image_log_config_from_runtime(
    log_dir: PathBuf,
    runtime_config: &llm_access_core::store::AdminRuntimeConfig,
) -> llm_access_codex_image::logging::ImageLogConfig {
    llm_access_codex_image::logging::ImageLogConfig {
        log_dir,
        max_file_bytes: runtime_config.usage_journal_max_file_bytes,
        max_file_age_ms: runtime_config.usage_journal_max_file_age_ms,
        max_files: usize::try_from(runtime_config.usage_journal_max_files.max(1))
            .unwrap_or(usize::MAX),
    }
}

fn attach_local_dispatch(repository: &PostgresControlRepository) -> Arc<LocalDispatchCache> {
    let cache = LocalDispatchCache::empty();
    repository.attach_local_dispatch(Arc::clone(&cache));
    cache
}

impl LlmAccessRuntime {
    /// Create runtime dependencies from explicit storage adapters.
    pub fn new(control_store: Arc<dyn ControlStore>) -> Self {
        Self::with_stores(LlmAccessStores {
            control_store,
            codex_reset_credit_store: Arc::new(EmptyCodexResetCreditStore),
            cluster_state: None,
            geoip: GeoIpResolver::disabled(),
            provider_route_store: Arc::new(EmptyProviderRouteStore),
            admin_config_store: Arc::new(EmptyAdminConfigStore),
            admin_key_store: Arc::new(EmptyAdminKeyStore),
            admin_account_group_store: Arc::new(EmptyAdminAccountGroupStore),
            admin_account_usage_store: Arc::new(EmptyAdminAccountUsageStore),
            admin_proxy_store: Arc::new(EmptyAdminProxyStore),
            admin_codex_account_store: Arc::new(EmptyAdminCodexAccountStore),
            admin_kiro_account_store: Arc::new(EmptyAdminKiroAccountStore),
            admin_kiro_model_store: Arc::new(EmptyAdminKiroModelStore),
            kiro_model_registry: Arc::new(crate::kiro_models::KiroModelRegistry::default()),
            admin_model_catalog_store: Arc::new(EmptyAdminModelCatalogStore),
            admin_anthropic_upstream_store: Arc::new(EmptyAdminAnthropicUpstreamStore),
            admin_moderation_store: Arc::new(EmptyAdminModerationStore),
            admin_review_queue_store: Arc::new(EmptyAdminReviewQueueStore),
            public_access_store: Arc::new(EmptyPublicAccessStore),
            public_community_store: Arc::new(EmptyPublicCommunityStore),
            public_usage_store: Arc::new(EmptyPublicUsageStore),
            public_submission_store: Arc::new(EmptyPublicSubmissionStore),
            public_status_store: Arc::new(EmptyPublicStatusStore),
            email_notifier: None,
            kiro_latency_ranker: Arc::new(KiroLatencyRanker::default()),
            codex_image_log_config: default_codex_image_log_config(
                std::env::temp_dir().join("llm-access-codex-image-logs"),
            ),
            codex_client_version: DEFAULT_CODEX_CLIENT_VERSION.to_string(),
            #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
            usage_journal_sink: None,
            usage_journal_dir: None,
            #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
            usage_event_flusher: None,
        })
    }

    /// Create runtime dependencies from explicit storage adapters.
    fn with_stores(stores: LlmAccessStores) -> Self {
        Self {
            oauth_repository: None,
            control_store: stores.control_store,
            codex_reset_credit_store: stores.codex_reset_credit_store,
            cluster_state: stores.cluster_state,
            geoip: stores.geoip,
            provider_route_store: stores.provider_route_store,
            admin_config_store: stores.admin_config_store,
            admin_key_store: stores.admin_key_store,
            admin_account_group_store: stores.admin_account_group_store,
            admin_account_usage_store: stores.admin_account_usage_store,
            admin_proxy_store: stores.admin_proxy_store,
            admin_codex_account_store: stores.admin_codex_account_store,
            admin_kiro_account_store: stores.admin_kiro_account_store,
            admin_kiro_model_store: stores.admin_kiro_model_store,
            kiro_model_registry: stores.kiro_model_registry,
            admin_model_catalog_store: stores.admin_model_catalog_store,
            admin_anthropic_upstream_store: stores.admin_anthropic_upstream_store,
            admin_moderation_store: stores.admin_moderation_store,
            admin_review_queue_store: stores.admin_review_queue_store,
            public_access_store: stores.public_access_store,
            public_community_store: stores.public_community_store,
            public_usage_store: stores.public_usage_store,
            public_submission_store: stores.public_submission_store,
            public_status_store: stores.public_status_store,
            email_notifier: stores.email_notifier,
            kiro_latency_ranker: stores.kiro_latency_ranker,
            codex_image_log_config: stores.codex_image_log_config,
            codex_client_version: stores.codex_client_version,
            #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
            usage_journal_sink: stores.usage_journal_sink,
            usage_journal_dir: stores.usage_journal_dir,
            #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
            usage_event_flusher: stores.usage_event_flusher,
        }
    }

    /// Open runtime dependencies from configured persistent storage.
    pub async fn from_storage_config(config: &StorageConfig) -> anyhow::Result<Self> {
        validate_state_root(config)?;
        let cluster_state =
            crate::cluster::ClusterRuntimeState::from_storage_config(config).await?;
        let geoip = GeoIpResolver::from_env()?;
        geoip.warmup().await;
        let email_notifier = crate::email::EmailNotifier::from_env()?.map(Arc::new);
        let database_url =
            std::env::var(&config.control_store.database_url_env).with_context(|| {
                format!("missing control database env `{}`", config.control_store.database_url_env)
            })?;
        let request_cache = resolve_request_cache_config(config)?;
        let proxy_scope = postgres_proxy_config_scope(config);
        let repository = PostgresControlRepository::connect_with_proxy_scope(
            &database_url,
            request_cache,
            proxy_scope,
        )
        .await?;
        let local_dispatch = attach_local_dispatch(&repository);
        let repository = Arc::new(repository);
        local_dispatch.start(
            Arc::new(PostgresDispatchSource::from_repo(&repository)),
            DispatchCacheConfig::default(),
        );
        let mut runtime = Self::from_open_repository(
            config,
            cluster_state,
            geoip,
            email_notifier,
            repository.clone(),
        )
        .await?;
        runtime.oauth_repository = Some(repository);
        if let Ok(cfg) = runtime
            .admin_config_store()
            .get_admin_runtime_config()
            .await
        {
            local_dispatch.set_max_bytes(cfg.dispatch_cache_max_bytes);
        }
        Ok(runtime)
    }

    async fn from_open_repository<R>(
        config: &StorageConfig,
        cluster_state: Option<Arc<crate::cluster::ClusterRuntimeState>>,
        geoip: GeoIpResolver,
        email_notifier: Option<Arc<crate::email::EmailNotifier>>,
        repository: Arc<R>,
    ) -> anyhow::Result<Self>
    where
        R: RuntimeRepository + 'static,
    {
        let initial_runtime_config = repository.get_admin_runtime_config().await?;
        crate::model_catalog_sync::restore_codex_model_catalog(
            repository
                .get_upstream_model_catalog(ProviderType::Codex)
                .await?
                .as_ref(),
        )?;
        let kiro_model_registry = Arc::new(crate::kiro_models::KiroModelRegistry::new(
            repository.list_admin_kiro_model_profiles().await?,
            crate::model_catalog_sync::persisted_kiro_upstream_models(
                repository
                    .get_upstream_model_catalog(ProviderType::Kiro)
                    .await?
                    .as_ref(),
            )?,
        )?);
        let codex_image_log_config = image_log_config_from_runtime(
            config.state_root.join("codex-image-logs"),
            &initial_runtime_config,
        );
        let codex_client_version = llm_access_codex::request::normalize_codex_client_version(
            &initial_runtime_config.codex_client_version,
        )
        .unwrap_or_else(|| DEFAULT_CODEX_CLIENT_VERSION.to_string());
        #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
        let runtime_config = Arc::new(RwLock::new(initial_runtime_config.clone()));
        #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
        let journal_usage = Arc::new(JournalUsageEventSink::open(
            config.usage_journal_dir.clone(),
            &initial_runtime_config,
        )?);
        #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
        let journal_usage_for_status = journal_usage.clone();
        #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
        let rollup_backlog =
            UsageRollupBacklog::open(config.usage_journal_dir.clone(), &initial_runtime_config)?;
        #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
        let initial_pending_rollups = PendingUsageRollups::default();
        #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
        let initial_pending_rollup_report = rollup_backlog
            .for_each_pending_batch(|batch| initial_pending_rollups.add_batch(batch))?;
        #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
        if initial_pending_rollup_report.loaded_batch_count > 0
            || initial_pending_rollup_report.quarantined_file_count > 0
        {
            tracing::error!(
                pending_batch_count = initial_pending_rollup_report.loaded_batch_count,
                loaded_file_count = initial_pending_rollup_report.loaded_file_count,
                sealed_file_count = initial_pending_rollup_report.sealed_file_count,
                quarantined_file_count = initial_pending_rollup_report.quarantined_file_count,
                bad_file_samples = ?initial_pending_rollup_report.bad_file_samples,
                "loaded durable control rollup backlog into pending quota overlay"
            );
        }
        #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
        let source_node_id = config
            .node_identity
            .as_ref()
            .map(|identity| identity.node_id.clone());
        #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
        let (usage_accounting, usage_event_flusher) = UsageAccounting::new(
            repository.clone(),
            journal_usage.clone(),
            journal_usage,
            runtime_config.clone(),
            rollup_backlog,
            initial_pending_rollups,
            source_node_id,
        )?;
        #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
        let control_store: Arc<dyn ControlStore> = Arc::new(UsageAccountingControlStore::new(
            repository.clone(),
            usage_accounting.clone(),
        ));
        #[cfg(not(any(feature = "duckdb-runtime", feature = "duckdb-bundled")))]
        let control_store: Arc<dyn ControlStore> = repository.clone();
        let provider_route_store: Arc<dyn ProviderRouteStore> = repository.clone();
        let codex_reset_credit_store: Arc<dyn CodexResetCreditStore> = repository.clone();
        #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
        let admin_config_store: Arc<dyn AdminConfigStore> = Arc::new(RecordingAdminConfigStore {
            admin_config_store: repository.clone(),
            runtime_config: runtime_config.clone(),
            budget: usage_accounting.budget.clone(),
        });
        #[cfg(not(any(feature = "duckdb-runtime", feature = "duckdb-bundled")))]
        let admin_config_store: Arc<dyn AdminConfigStore> = repository.clone();
        #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
        let admin_key_store: Arc<dyn AdminKeyStore> = Arc::new(UsageAccountingAdminKeyStore {
            admin_key_store: repository.clone(),
            usage_accounting: usage_accounting.clone(),
        });
        #[cfg(not(any(feature = "duckdb-runtime", feature = "duckdb-bundled")))]
        let admin_key_store: Arc<dyn AdminKeyStore> = repository.clone();
        let admin_account_group_store: Arc<dyn AdminAccountGroupStore> = repository.clone();
        let admin_account_usage_store: Arc<dyn AdminAccountUsageStore> = repository.clone();
        let admin_proxy_store: Arc<dyn AdminProxyStore> = repository.clone();
        let admin_codex_account_store: Arc<dyn AdminCodexAccountStore> = repository.clone();
        let admin_kiro_account_store: Arc<dyn AdminKiroAccountStore> = repository.clone();
        let admin_kiro_model_store: Arc<dyn AdminKiroModelStore> = repository.clone();
        let admin_model_catalog_store: Arc<dyn AdminModelCatalogStore> = repository.clone();
        let admin_anthropic_upstream_store: Arc<dyn AdminAnthropicUpstreamStore> =
            repository.clone();
        let admin_moderation_store: Arc<dyn AdminModerationStore> = repository.clone();
        let admin_review_queue_store: Arc<dyn AdminReviewQueueStore> = repository.clone();
        #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
        let public_access_store: Arc<dyn PublicAccessStore> =
            Arc::new(UsageAccountingPublicAccessStore {
                public_access_store: repository.clone(),
                usage_accounting: usage_accounting.clone(),
            });
        #[cfg(not(any(feature = "duckdb-runtime", feature = "duckdb-bundled")))]
        let public_access_store: Arc<dyn PublicAccessStore> = repository.clone();
        let public_community_store: Arc<dyn PublicCommunityStore> = repository.clone();
        #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
        let public_usage_store: Arc<dyn PublicUsageStore> =
            Arc::new(UsageAccountingPublicUsageStore {
                public_usage_store: repository.clone(),
                usage_accounting,
            });
        #[cfg(not(any(feature = "duckdb-runtime", feature = "duckdb-bundled")))]
        let public_usage_store: Arc<dyn PublicUsageStore> = repository.clone();
        let public_submission_store: Arc<dyn PublicSubmissionStore> = repository.clone();
        let public_status_store: Arc<dyn PublicStatusStore> = repository;
        Ok(Self::with_stores(LlmAccessStores {
            control_store,
            codex_reset_credit_store,
            cluster_state,
            geoip,
            provider_route_store,
            admin_config_store,
            admin_key_store,
            admin_account_group_store,
            admin_account_usage_store,
            admin_proxy_store,
            admin_codex_account_store,
            admin_kiro_account_store,
            admin_kiro_model_store,
            kiro_model_registry,
            admin_model_catalog_store,
            admin_anthropic_upstream_store,
            admin_moderation_store,
            admin_review_queue_store,
            public_access_store,
            public_community_store,
            public_usage_store,
            public_submission_store,
            public_status_store,
            email_notifier,
            kiro_latency_ranker: Arc::new(KiroLatencyRanker::default()),
            codex_image_log_config,
            codex_client_version,
            #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
            usage_journal_sink: Some(journal_usage_for_status),
            usage_journal_dir: Some(config.usage_journal_dir.clone()),
            #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
            usage_event_flusher: Some(usage_event_flusher),
        }))
    }

    /// Shared control store used by request handlers.
    pub fn control_store(&self) -> Arc<dyn ControlStore> {
        Arc::clone(&self.control_store)
    }

    /// Durable claim/replay store for explicit Codex reset-credit actions.
    pub fn codex_reset_credit_store(&self) -> Arc<dyn CodexResetCreditStore> {
        Arc::clone(&self.codex_reset_credit_store)
    }

    /// Override reset-credit persistence for isolated service tests.
    pub fn with_codex_reset_credit_store(mut self, store: Arc<dyn CodexResetCreditStore>) -> Self {
        self.codex_reset_credit_store = store;
        self
    }

    /// Shared cluster state when this deployment participates in multi-node
    /// mode.
    pub fn cluster_state(&self) -> Option<Arc<crate::cluster::ClusterRuntimeState>> {
        self.cluster_state.clone()
    }

    pub(crate) fn geoip(&self) -> GeoIpResolver {
        self.geoip.clone()
    }

    /// Provider route store used by data-plane dispatch.
    pub fn provider_route_store(&self) -> Arc<dyn ProviderRouteStore> {
        Arc::clone(&self.provider_route_store)
    }

    /// Admin config store used by local admin endpoints.
    pub fn admin_config_store(&self) -> Arc<dyn AdminConfigStore> {
        Arc::clone(&self.admin_config_store)
    }

    /// In-memory Kiro latency ranking cache used by provider dispatch.
    pub(crate) fn kiro_latency_ranker(&self) -> Arc<KiroLatencyRanker> {
        Arc::clone(&self.kiro_latency_ranker)
    }

    /// Image request log config used by the integrated Codex image gateway.
    pub(crate) fn codex_image_log_config(&self) -> llm_access_codex_image::logging::ImageLogConfig {
        self.codex_image_log_config.clone()
    }

    /// Codex client version used by provider-side Codex requests.
    pub(crate) fn codex_client_version(&self) -> String {
        self.codex_client_version.clone()
    }

    /// Admin key store used by local admin endpoints.
    pub fn admin_key_store(&self) -> Arc<dyn AdminKeyStore> {
        Arc::clone(&self.admin_key_store)
    }

    /// Admin account-group store used by local admin endpoints.
    pub fn admin_account_group_store(&self) -> Arc<dyn AdminAccountGroupStore> {
        Arc::clone(&self.admin_account_group_store)
    }

    /// Durable account usage and model price administration.
    pub fn admin_account_usage_store(&self) -> Arc<dyn AdminAccountUsageStore> {
        Arc::clone(&self.admin_account_usage_store)
    }

    /// Admin proxy store used by local admin endpoints.
    pub fn admin_proxy_store(&self) -> Arc<dyn AdminProxyStore> {
        Arc::clone(&self.admin_proxy_store)
    }

    /// Admin Codex account store used by local admin endpoints.
    pub fn admin_codex_account_store(&self) -> Arc<dyn AdminCodexAccountStore> {
        Arc::clone(&self.admin_codex_account_store)
    }

    /// Admin Kiro account store used by local admin endpoints.
    pub fn admin_kiro_account_store(&self) -> Arc<dyn AdminKiroAccountStore> {
        Arc::clone(&self.admin_kiro_account_store)
    }

    /// Global Kiro model-profile persistence.
    pub fn admin_kiro_model_store(&self) -> Arc<dyn AdminKiroModelStore> {
        Arc::clone(&self.admin_kiro_model_store)
    }

    /// Validated in-memory Kiro model registry.
    pub(crate) fn kiro_model_registry(&self) -> Arc<crate::kiro_models::KiroModelRegistry> {
        Arc::clone(&self.kiro_model_registry)
    }

    /// Persisted upstream model catalogs that seed the model registries.
    pub fn admin_model_catalog_store(&self) -> Arc<dyn AdminModelCatalogStore> {
        Arc::clone(&self.admin_model_catalog_store)
    }

    /// Admin direct Anthropic upstream store used by Kiro gateway endpoints.
    pub fn admin_anthropic_upstream_store(&self) -> Arc<dyn AdminAnthropicUpstreamStore> {
        Arc::clone(&self.admin_anthropic_upstream_store)
    }

    /// Keyword moderation store used by the moderation gate and admin
    /// endpoints.
    pub fn admin_moderation_store(&self) -> Arc<dyn AdminModerationStore> {
        Arc::clone(&self.admin_moderation_store)
    }

    /// Admin review queue store used by local admin endpoints.
    pub fn admin_review_queue_store(&self) -> Arc<dyn AdminReviewQueueStore> {
        Arc::clone(&self.admin_review_queue_store)
    }

    /// Public access store used by unauthenticated public endpoints.
    pub fn public_access_store(&self) -> Arc<dyn PublicAccessStore> {
        Arc::clone(&self.public_access_store)
    }

    /// Public community store used by unauthenticated public endpoints.
    pub fn public_community_store(&self) -> Arc<dyn PublicCommunityStore> {
        Arc::clone(&self.public_community_store)
    }

    /// Public usage store used by unauthenticated public endpoints.
    pub fn public_usage_store(&self) -> Arc<dyn PublicUsageStore> {
        Arc::clone(&self.public_usage_store)
    }

    /// Journal root used by producer-side status views.
    pub(crate) fn usage_journal_dir(&self) -> Option<PathBuf> {
        self.usage_journal_dir.clone()
    }

    /// Producer-side journal sink used for live status views.
    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    pub(crate) fn usage_journal_sink(&self) -> Option<Arc<JournalUsageEventSink>> {
        self.usage_journal_sink.clone()
    }

    /// Public submission store used by unauthenticated public endpoints.
    pub fn public_submission_store(&self) -> Arc<dyn PublicSubmissionStore> {
        Arc::clone(&self.public_submission_store)
    }

    /// Public status store used by unauthenticated public endpoints.
    pub fn public_status_store(&self) -> Arc<dyn PublicStatusStore> {
        Arc::clone(&self.public_status_store)
    }

    pub(crate) fn email_notifier(&self) -> Option<Arc<crate::email::EmailNotifier>> {
        self.email_notifier.clone()
    }

    /// Flush queued usage events before shutdown.
    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    pub async fn shutdown_usage_events(&self) {
        if let Some(flusher) = &self.usage_event_flusher {
            flusher.shutdown().await;
        }
    }

    /// No-op when DuckDB usage persistence is not compiled in.
    #[cfg(not(any(feature = "duckdb-runtime", feature = "duckdb-bundled")))]
    pub async fn shutdown_usage_events(&self) {}
}

fn postgres_proxy_config_scope(config: &StorageConfig) -> ProxyConfigScope {
    match config.node_identity.as_ref() {
        Some(identity) if identity.node_class == crate::cluster::NodeClass::Edge => {
            ProxyConfigScope::node(identity.node_id.clone())
        },
        _ => ProxyConfigScope::core(),
    }
}

#[derive(Debug, Clone, Copy)]
struct UsageFlushConfig {
    batch_size: usize,
    flush_interval: Duration,
    max_buffer_bytes: usize,
}

fn usage_flush_config(runtime_config: &AdminRuntimeConfig) -> UsageFlushConfig {
    UsageFlushConfig {
        batch_size: runtime_config.usage_event_flush_batch_size.max(1) as usize,
        flush_interval: Duration::from_secs(
            runtime_config.usage_event_flush_interval_seconds.max(1),
        ),
        max_buffer_bytes: runtime_config.usage_event_flush_max_buffer_bytes.max(1) as usize,
    }
}

pub(crate) fn estimate_usage_event_bytes(event: &UsageEvent) -> usize {
    // Account for allocated String capacity, including a large capture buffer
    // whose final content is short. Shared request bodies are counted
    // conservatively per field without serializing or copying their contents.
    let strings = [
        Some(&event.event_id),
        Some(&event.key_id),
        Some(&event.key_name),
        event.account_name.as_ref(),
        event.account_group_id_at_event.as_ref(),
        Some(&event.request_method),
        Some(&event.request_url),
        Some(&event.endpoint),
        event.model.as_ref(),
        event.mapped_model.as_ref(),
        event.routing_diagnostics_json.as_ref(),
        event.credit_usage.as_ref(),
        Some(&event.client_ip),
        Some(&event.ip_region),
        Some(&event.request_headers_json),
        event.last_message_content.as_ref(),
        event.error_message.as_ref(),
        event.error_class.as_ref(),
        event.error_body.as_ref(),
        event.response_body.as_ref(),
        event.upstream_request.method.as_ref(),
        event.upstream_request.url.as_ref(),
        event.upstream_request.headers_json.as_ref(),
        event.stream.final_event_type.as_ref(),
    ];
    std::mem::size_of::<UsageEvent>()
        + strings
            .into_iter()
            .flatten()
            .map(String::capacity)
            .sum::<usize>()
        + event
            .client_request_body_json
            .as_deref()
            .map_or(0, str::len)
        + event
            .upstream_request_body_json
            .as_deref()
            .map_or(0, str::len)
        + event.full_request_json.as_deref().map_or(0, str::len)
        + event.retry.same_account_retry_reasons.capacity() * std::mem::size_of::<String>()
        + event
            .retry
            .same_account_retry_reasons
            .iter()
            .map(String::capacity)
            .sum::<usize>()
}

#[derive(Default)]
pub(crate) struct PendingUsageRollups {
    inner: RwLock<PendingUsageRollupsInner>,
}

#[derive(Default)]
struct PendingUsageRollupsInner {
    rollups: HashMap<String, KeyUsageRollupDelta>,
    last_used_counts: HashMap<String, BTreeMap<i64, usize>>,
}

impl PendingUsageRollups {
    fn add_events(&self, events: &[UsageEvent]) -> anyhow::Result<()> {
        let batch = UsageRollupBatch::from_usage_events(
            "pending-events".to_string(),
            None,
            now_ms(),
            events,
        )
        .context("aggregate pending usage rollups")?;
        self.add_batch(&batch)
    }

    fn subtract_events(&self, events: &[UsageEvent]) -> anyhow::Result<()> {
        let batch = UsageRollupBatch::from_usage_events(
            "pending-events".to_string(),
            None,
            now_ms(),
            events,
        )
        .context("aggregate pending usage rollups")?;
        self.subtract_batch(&batch)
    }

    pub(crate) fn add_batch(&self, batch: &UsageRollupBatch) -> anyhow::Result<()> {
        let mut inner = self
            .inner
            .write()
            .map_err(|_| anyhow!("pending usage rollups lock poisoned"))?;
        increment_pending_last_used_batch(&mut inner.last_used_counts, batch);
        for delta in &batch.deltas {
            inner
                .rollups
                .entry(delta.key_id.clone())
                .and_modify(|current| current.add_assign(delta))
                .or_insert_with(|| delta.clone());
        }
        Ok(())
    }

    fn subtract_batch(&self, batch: &UsageRollupBatch) -> anyhow::Result<()> {
        let mut inner = self
            .inner
            .write()
            .map_err(|_| anyhow!("pending usage rollups lock poisoned"))?;
        subtract_pending_last_used_batch(&mut inner.last_used_counts, batch);
        for delta in &batch.deltas {
            let next_last_used = pending_last_used_for_key(&inner.last_used_counts, delta);
            if let Some(entry) = inner.rollups.get_mut(&delta.key_id) {
                entry.subtract_assign(delta);
                entry.last_used_at_ms = next_last_used;
                if entry.is_zero() {
                    inner.rollups.remove(&delta.key_id);
                    inner.last_used_counts.remove(&delta.key_id);
                }
            }
        }
        Ok(())
    }

    fn subtract_batches(&self, batches: &[UsageRollupBatch]) -> anyhow::Result<()> {
        for batch in batches {
            self.subtract_batch(batch)?;
        }
        Ok(())
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled", test))]
    fn delta_for_key(&self, key_id: &str) -> Option<KeyUsageRollupDelta> {
        self.inner
            .read()
            .ok()
            .and_then(|inner| inner.rollups.get(key_id).cloned())
    }
}

fn increment_pending_last_used_batch(
    counts_by_key: &mut HashMap<String, BTreeMap<i64, usize>>,
    batch: &UsageRollupBatch,
) {
    let mut represented_keys = HashSet::new();
    for entry in &batch.last_used_at_ms_counts {
        represented_keys.insert(entry.key_id.as_str());
        let counts = counts_by_key.entry(entry.key_id.clone()).or_default();
        let count = counts.entry(entry.last_used_at_ms).or_insert(0);
        *count = count.saturating_add(usize::try_from(entry.count).unwrap_or(usize::MAX));
    }
    for delta in &batch.deltas {
        if represented_keys.contains(delta.key_id.as_str()) {
            continue;
        }
        let Some(last_used_at_ms) = delta.last_used_at_ms else {
            continue;
        };
        let counts = counts_by_key.entry(delta.key_id.clone()).or_default();
        *counts.entry(last_used_at_ms).or_insert(0) += 1;
    }
}

fn subtract_pending_last_used_batch(
    counts_by_key: &mut HashMap<String, BTreeMap<i64, usize>>,
    batch: &UsageRollupBatch,
) {
    let mut represented_keys = HashSet::new();
    for entry in &batch.last_used_at_ms_counts {
        represented_keys.insert(entry.key_id.as_str());
        decrement_pending_last_used_count(
            counts_by_key,
            &entry.key_id,
            entry.last_used_at_ms,
            usize::try_from(entry.count).unwrap_or(usize::MAX),
        );
    }
    for delta in &batch.deltas {
        if represented_keys.contains(delta.key_id.as_str()) {
            continue;
        }
        let Some(last_used_at_ms) = delta.last_used_at_ms else {
            continue;
        };
        decrement_pending_last_used_count(counts_by_key, &delta.key_id, last_used_at_ms, 1);
    }
}

fn decrement_pending_last_used_count(
    counts_by_key: &mut HashMap<String, BTreeMap<i64, usize>>,
    key_id: &str,
    last_used_at_ms: i64,
    count: usize,
) {
    let Some(counts) = counts_by_key.get_mut(key_id) else {
        return;
    };
    if let Some(current) = counts.get_mut(&last_used_at_ms) {
        *current = current.saturating_sub(count);
        if *current == 0 {
            counts.remove(&last_used_at_ms);
        }
    }
    if counts.is_empty() {
        counts_by_key.remove(key_id);
    }
}

fn pending_last_used_for_key(
    counts_by_key: &HashMap<String, BTreeMap<i64, usize>>,
    delta: &KeyUsageRollupDelta,
) -> Option<i64> {
    counts_by_key
        .get(&delta.key_id)
        .and_then(|counts| counts.keys().next_back().copied())
}

#[derive(Debug, Default)]
struct UsageRollupRetryState {
    attempts: usize,
    suspended_until: Option<Instant>,
}

#[derive(Debug, Clone, Copy)]
struct UsageRollupFailureAttempt {
    attempt: usize,
    retry_suspended: bool,
    retry_after: Option<Duration>,
}

impl UsageRollupRetryState {
    fn retry_suspended(&self, now: Instant) -> bool {
        self.suspended_until.is_some_and(|until| now < until)
    }

    fn retry_after(&self, now: Instant) -> Option<Duration> {
        self.suspended_until
            .and_then(|until| until.checked_duration_since(now))
    }

    fn reenable_if_ready(&mut self, now: Instant) -> bool {
        if self.suspended_until.is_some_and(|until| now >= until) {
            self.suspended_until = None;
            self.attempts = 0;
            return true;
        }
        false
    }

    fn record_success(&mut self) -> bool {
        let had_retry_state = self.attempts > 0 || self.suspended_until.is_some();
        self.attempts = 0;
        self.suspended_until = None;
        had_retry_state
    }

    fn record_failure(
        &mut self,
        now: Instant,
        flush_interval: Duration,
    ) -> UsageRollupFailureAttempt {
        self.attempts = self.attempts.saturating_add(1);
        if self.attempts >= USAGE_EVENT_ROLLUP_MAX_ATTEMPTS {
            let retry_after = usage_rollup_retry_backoff(flush_interval);
            self.suspended_until = Some(now + retry_after);
            return UsageRollupFailureAttempt {
                attempt: self.attempts,
                retry_suspended: true,
                retry_after: Some(retry_after),
            };
        }
        UsageRollupFailureAttempt {
            attempt: self.attempts,
            retry_suspended: false,
            retry_after: None,
        }
    }
}

fn usage_rollup_retry_backoff(flush_interval: Duration) -> Duration {
    flush_interval
        .saturating_mul(USAGE_EVENT_ROLLUP_RETRY_BACKOFF_MULTIPLIER)
        .max(Duration::from_secs(3))
}

struct PendingUsageBatch {
    reservation: Option<Arc<dyn llm_access_core::store::UsageRequestLease>>,
    events: Vec<UsageEvent>,
    bytes: crate::usage_budget::UsageBytes,
}

pub(crate) struct UsageAccounting {
    admission: Arc<crate::usage_admission::UsageAdmission>,
    tx: mpsc::UnboundedSender<PendingUsageBatch>,
    budget: Arc<crate::usage_budget::UsageBudget>,
    runtime_config: Arc<RwLock<AdminRuntimeConfig>>,
    pending_rollups: Arc<PendingUsageRollups>,
}

impl UsageAccounting {
    pub(crate) fn new(
        rollup_sink: Arc<dyn UsageRollupBatchSink>,
        journal_sink: Arc<JournalUsageEventSink>,
        analytics_sink: Arc<dyn UsageEventSink>,
        runtime_config: Arc<RwLock<AdminRuntimeConfig>>,
        rollup_backlog: UsageRollupBacklog,
        initial_pending_rollups: PendingUsageRollups,
        source_node_id: Option<String>,
    ) -> anyhow::Result<(Arc<Self>, Arc<UsageEventFlusherHandle>)> {
        let (tx, rx) = mpsc::unbounded_channel();
        let budget = Arc::new(crate::usage_budget::UsageBudget::default());
        let pending_rollups = Arc::new(initial_pending_rollups);
        let admission = Arc::new(crate::usage_admission::UsageAdmission::from_env()?);
        let handle = spawn_usage_event_flusher(UsageEventFlusherParts {
            admission: admission.clone(),
            rollup_sink,
            journal_sink,
            analytics_sink,
            pending_rollups: pending_rollups.clone(),
            runtime_config: runtime_config.clone(),
            rollup_backlog,
            source_node_id,
            rx,
            budget: budget.clone(),
        });
        Ok((
            Arc::new(Self {
                admission,
                tx,
                pending_rollups,
                budget,
                runtime_config,
            }),
            handle,
        ))
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    fn overlay_authenticated_key(&self, mut key: AuthenticatedKey) -> AuthenticatedKey {
        if let Some(delta) = self.pending_rollups.delta_for_key(&key.key_id) {
            key.billable_tokens_used = key
                .billable_tokens_used
                .saturating_add(delta.billable_tokens);
        }
        key
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    fn overlay_admin_key(&self, mut key: AdminKey) -> AdminKey {
        if let Some(delta) = self.pending_rollups.delta_for_key(&key.id) {
            key.usage_input_uncached_tokens =
                add_i64_to_u64(key.usage_input_uncached_tokens, delta.input_uncached_tokens);
            key.usage_input_cached_tokens =
                add_i64_to_u64(key.usage_input_cached_tokens, delta.input_cached_tokens);
            key.usage_output_tokens = add_i64_to_u64(key.usage_output_tokens, delta.output_tokens);
            key.usage_credit_total += delta.credit_total;
            key.usage_credit_missing_events =
                add_i64_to_u64(key.usage_credit_missing_events, delta.credit_missing_events);
            key.remaining_billable = key.remaining_billable.saturating_sub(delta.billable_tokens);
            key.last_used_at = max_optional_ms(key.last_used_at, delta.last_used_at_ms);
        }
        key
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    fn overlay_public_access_key(&self, mut key: PublicAccessKey) -> PublicAccessKey {
        if let Some(delta) = self.pending_rollups.delta_for_key(&key.key_id) {
            key.usage_input_uncached_tokens =
                add_i64_to_u64(key.usage_input_uncached_tokens, delta.input_uncached_tokens);
            key.usage_input_cached_tokens =
                add_i64_to_u64(key.usage_input_cached_tokens, delta.input_cached_tokens);
            key.usage_output_tokens = add_i64_to_u64(key.usage_output_tokens, delta.output_tokens);
            key.usage_billable_tokens =
                add_i64_to_u64(key.usage_billable_tokens, delta.billable_tokens);
            key.last_used_at_ms = max_optional_ms(key.last_used_at_ms, delta.last_used_at_ms);
        }
        key
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    fn overlay_public_usage_key(&self, mut key: PublicUsageLookupKey) -> PublicUsageLookupKey {
        if let Some(delta) = self.pending_rollups.delta_for_key(&key.key_id) {
            key.usage_input_uncached_tokens =
                add_i64_to_u64(key.usage_input_uncached_tokens, delta.input_uncached_tokens);
            key.usage_input_cached_tokens =
                add_i64_to_u64(key.usage_input_cached_tokens, delta.input_cached_tokens);
            key.usage_output_tokens = add_i64_to_u64(key.usage_output_tokens, delta.output_tokens);
            key.usage_billable_tokens =
                add_i64_to_u64(key.usage_billable_tokens, delta.billable_tokens);
            key.usage_credit_total += delta.credit_total;
            key.usage_credit_missing_events =
                add_i64_to_u64(key.usage_credit_missing_events, delta.credit_missing_events);
            key.last_used_at_ms = max_optional_ms(key.last_used_at_ms, delta.last_used_at_ms);
        }
        key
    }

    pub(crate) fn update_config(&self, config: AdminRuntimeConfig) {
        let mut current = self.runtime_config.write().expect("usage config");
        let changed = current.usage_event_flush_batch_size != config.usage_event_flush_batch_size
            || current.usage_event_flush_interval_seconds
                != config.usage_event_flush_interval_seconds
            || current.usage_event_flush_max_buffer_bytes
                != config.usage_event_flush_max_buffer_bytes;
        *current = config;
        drop(current);
        if changed {
            self.budget.flush.notify_one();
        }
    }

    fn byte_limit(&self) -> usize {
        self.runtime_config
            .read()
            .expect("usage config")
            .usage_event_flush_max_buffer_bytes
            .max(1) as usize
    }

    pub(crate) fn reserve_request(
        &self,
        body_bytes: usize,
    ) -> anyhow::Result<Arc<dyn llm_access_core::store::UsageRequestLease>> {
        let result = self.admission.reserve(body_bytes);
        if result.is_err() {
            self.budget.flush.notify_one();
        }
        result
    }

    pub(crate) async fn reserve_request_wait(
        &self,
        body_bytes: usize,
    ) -> anyhow::Result<Arc<dyn llm_access_core::store::UsageRequestLease>> {
        self.admission
            .reserve_wait(body_bytes, &self.budget.flush)
            .await
    }

    async fn enqueue_events(&self, events: Vec<UsageEvent>) -> anyhow::Result<()> {
        self.enqueue_reserved(events, None).await
    }

    pub(crate) async fn enqueue_reserved(
        &self,
        mut events: Vec<UsageEvent>,
        reservation: Option<Arc<dyn llm_access_core::store::UsageRequestLease>>,
    ) -> anyhow::Result<()> {
        for event in &mut events {
            crate::usage_retention::apply_request_body_retention(event);
        }
        if let Some(lease) = &reservation {
            lease.account_payload_bytes(events.iter().map(estimate_usage_event_bytes).sum());
        }
        let mut events = events.into_iter().peekable();
        while events.peek().is_some() {
            let limit = self.byte_limit();
            let (batch, bytes) = take_usage_batch(&mut events, limit);
            let permit = self.budget.acquire(bytes, limit).await?;
            self.send_events(batch, permit, reservation.clone())?;
        }
        Ok(())
    }

    fn send_events(
        &self,
        events: Vec<UsageEvent>,
        bytes: crate::usage_budget::UsageBytes,
        reservation: Option<Arc<dyn llm_access_core::store::UsageRequestLease>>,
    ) -> anyhow::Result<()> {
        self.pending_rollups.add_events(&events)?;
        self.tx
            .send(PendingUsageBatch {
                reservation,
                events,
                bytes,
            })
            .map_err(|error| {
                let _ = self.pending_rollups.subtract_events(&error.0.events);
                anyhow!("usage writer has stopped")
            })?;
        if self.admission.is_closed() || self.admission.under_pressure() {
            self.budget.flush.notify_one();
        }
        Ok(())
    }
}

// Split caller-supplied batches too: only ONE oversized record may exceed
// the byte budget, not an arbitrary Vec of otherwise small records.
fn take_usage_batch(
    events: &mut std::iter::Peekable<std::vec::IntoIter<UsageEvent>>,
    limit: usize,
) -> (Vec<UsageEvent>, usize) {
    let mut batch = Vec::with_capacity(1);
    let mut bytes: usize = 0;
    while let Some(event) = events.peek() {
        let size = estimate_usage_event_bytes(event);
        if !batch.is_empty() && bytes.saturating_add(size) > limit {
            break;
        }
        bytes = bytes.saturating_add(size);
        batch.push(events.next().expect("peeked usage event"));
    }
    batch.shrink_to_fit();
    (batch, bytes)
}

#[async_trait]
impl UsageEventSink for UsageAccounting {
    async fn append_usage_events(&self, events: &[UsageEvent]) -> anyhow::Result<()> {
        self.enqueue_events(events.to_vec()).await
    }

    async fn append_usage_events_owned(&self, events: Vec<UsageEvent>) -> anyhow::Result<()> {
        self.enqueue_events(events).await
    }
}

#[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
fn add_i64_to_u64(value: u64, delta: i64) -> u64 {
    value.saturating_add(delta.max(0) as u64)
}

#[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
fn max_optional_ms(current: Option<i64>, next: Option<i64>) -> Option<i64> {
    match (current, next) {
        (Some(current), Some(next)) => Some(current.max(next)),
        (None, next) => next,
        (current, None) => current,
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

async fn prune_usage_rollup_batch_markers_if_due(
    rollup_sink: &dyn UsageRollupBatchSink,
    last_prune_at: &mut Option<Instant>,
    now: Instant,
    rollup_backlog: &UsageRollupBacklog,
) {
    if last_prune_at.is_some_and(|last| {
        now.saturating_duration_since(last) < USAGE_ROLLUP_BATCH_MARKER_PRUNE_INTERVAL
    }) {
        return;
    }
    match rollup_backlog.sealed_file_count() {
        Ok(count) if count > 0 => {
            tracing::debug!(
                sealed_file_count = count,
                "skipping usage rollup applied-batch marker prune until disk backlog is drained"
            );
            return;
        },
        Ok(_) => {},
        Err(err) => {
            tracing::warn!(
                "failed to count usage rollup disk backlog before marker prune; skipping prune: \
                 {err:#}"
            );
            return;
        },
    }
    *last_prune_at = Some(now);
    let retention_ms =
        i64::try_from(USAGE_ROLLUP_BATCH_MARKER_RETENTION.as_millis()).unwrap_or(i64::MAX);
    let cutoff_ms = now_ms().saturating_sub(retention_ms);
    match rollup_sink
        .prune_usage_rollup_batch_markers(cutoff_ms)
        .await
    {
        Ok(deleted) if deleted > 0 => tracing::info!(
            deleted_marker_count = deleted,
            cutoff_ms,
            retention_ms,
            "pruned old usage rollup applied-batch markers"
        ),
        Ok(_) => tracing::debug!(
            cutoff_ms,
            retention_ms,
            "usage rollup applied-batch marker prune found no old rows"
        ),
        Err(err) => tracing::warn!(
            cutoff_ms,
            retention_ms,
            "failed to prune usage rollup applied-batch markers: {err:#}"
        ),
    }
}

struct UsageEventFlusherParts {
    admission: Arc<crate::usage_admission::UsageAdmission>,
    rollup_sink: Arc<dyn UsageRollupBatchSink>,
    journal_sink: Arc<JournalUsageEventSink>,
    analytics_sink: Arc<dyn UsageEventSink>,
    pending_rollups: Arc<PendingUsageRollups>,
    runtime_config: Arc<RwLock<AdminRuntimeConfig>>,
    rollup_backlog: UsageRollupBacklog,
    source_node_id: Option<String>,
    rx: mpsc::UnboundedReceiver<PendingUsageBatch>,
    budget: Arc<crate::usage_budget::UsageBudget>,
}

// Wake blocked producers even if persistence exits by panic.
struct UsageWriterExit {
    admission: Arc<crate::usage_admission::UsageAdmission>,
    budget: Arc<crate::usage_budget::UsageBudget>,
    done: watch::Sender<bool>,
}
impl Drop for UsageWriterExit {
    fn drop(&mut self) {
        self.admission.close();
        self.budget.close();
        let _ = self.done.send(true);
    }
}

fn spawn_usage_event_flusher(parts: UsageEventFlusherParts) -> Arc<UsageEventFlusherHandle> {
    let UsageEventFlusherParts {
        admission,
        rollup_sink,
        journal_sink,
        analytics_sink,
        pending_rollups,
        runtime_config,
        mut rollup_backlog,
        source_node_id,
        mut rx,
        budget,
    } = parts;
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let (writer_done, mut writer_done_rx) = watch::channel(false);
    let rollup_ready = Arc::new(tokio::sync::Notify::new());
    rollup_ready.notify_one();
    let replay_ready = rollup_ready.clone();
    let mut replay_backlog = rollup_backlog.replay_reader();
    let replay_config = runtime_config.clone();
    let replay_pending = pending_rollups.clone();
    let replay_sink = analytics_sink.clone();
    let replay_source = source_node_id.clone();
    let replay_runtime = tokio::runtime::Handle::current();
    // Remote latency retains only compact rollup deltas, never request bodies.
    let rollup_join = tokio::task::spawn_blocking(move || {
        replay_runtime.block_on(async move {
            let mut retry = UsageRollupRetryState::default();
            let mut empty = Vec::new();
            let mut bytes = 0;
            let mut flush_count = 0;
            let mut last_prune_at = None;
            loop {
                let config = usage_flush_config(&replay_config.read().expect("usage config"));
                tokio::select! {
                    _ = replay_ready.notified() => {},
                    _ = time::sleep(config.flush_interval) => {},
                    _ = writer_done_rx.changed() => {},
                }
                retry.reenable_if_ready(Instant::now());
                loop {
                    let before = replay_backlog.sealed_file_count().unwrap_or(0);
                    if before == 0 || retry.retry_suspended(Instant::now()) {
                        break;
                    }
                    flush_rollup_backlog(
                        &UsageEventFlushTargets {
                            rollup_sink: rollup_sink.as_ref(),
                            analytics_sink: replay_sink.as_ref(),
                            pending_rollups: &replay_pending,
                            source_node_id: replay_source.as_deref(),
                        },
                        &mut UsageEventFlushState {
                            buffer: &mut empty,
                            buffered_bytes: &mut bytes,
                            flush_count: &mut flush_count,
                            rollup_retry: &mut retry,
                            flush_interval: config.flush_interval,
                            rollup_backlog: &mut replay_backlog,
                        },
                        "shared usage rollup replay failed",
                    )
                    .await;
                    if replay_backlog.sealed_file_count().unwrap_or(before) >= before {
                        break;
                    }
                }
                prune_usage_rollup_batch_markers_if_due(
                    rollup_sink.as_ref(),
                    &mut last_prune_at,
                    Instant::now(),
                    &replay_backlog,
                )
                .await;
                if *writer_done_rx.borrow() {
                    break;
                }
            }
        })
    });
    let runtime = tokio::runtime::Handle::current();
    let flush_budget = budget.clone();
    let writer_admission = admission.clone();
    let work = async move {
        let _exit = UsageWriterExit {
            admission: writer_admission,
            budget: budget.clone(),
            done: writer_done,
        };
        let mut buffer = Vec::new();
        let mut buffered_bytes = 0usize;
        let mut permits = Vec::new();
        let mut reservations = Vec::new();
        let mut flush_count = 0u64;
        let mut unused_retry = UsageRollupRetryState::default();
        let mut closing = false;
        let mut deadline = Instant::now();
        let mut forced_flush = false;
        loop {
            let config = usage_flush_config(&runtime_config.read().expect("usage config"));
            if buffer.is_empty() {
                deadline = Instant::now() + config.flush_interval;
            }
            let mut flush = closing || forced_flush;
            if !closing && (!forced_flush || buffer.is_empty()) {
                tokio::select! {
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            closing = true;
                            budget.close();
                            rx.close();
                            flush = true;
                        }
                    },
                    pending = rx.recv() => {
                        match pending {
                            Some(pending) => {
                                append_usage_event_batch(&mut buffer, &mut buffered_bytes, pending.events);
                                permits.push(pending.bytes);
                                reservations.push(pending.reservation);
                            },
                            None => { closing = true; budget.close(); flush = true; },
                        }
                    },
                    _ = budget.flush.notified() => { flush = true; },
                    _ = time::sleep_until(time::Instant::from_std(deadline)) => {
                        flush = true;
                        journal_sink.maintain();
                    },
                }
            }
            // Everything already accepted is charged to the SAME byte budget,
            // including this buffer and the batch currently being written.
            while closing
                || (buffer.len() < config.batch_size && buffered_bytes < config.max_buffer_bytes)
            {
                let Ok(pending) = rx.try_recv() else {
                    break;
                };
                append_usage_event_batch(&mut buffer, &mut buffered_bytes, pending.events);
                permits.push(pending.bytes);
                reservations.push(pending.reservation);
            }
            flush |= buffer.len() >= config.batch_size
                || buffered_bytes >= config.max_buffer_bytes
                || budget.used() >= config.max_buffer_bytes;
            if flush && !buffer.is_empty() {
                flush_usage_event_buffer(
                    UsageEventFlushTargets {
                        // Local persistence does not call this remote target.
                        rollup_sink: &llm_access_core::store::NoopUsageRollupBatchSink,
                        analytics_sink: analytics_sink.as_ref(),
                        pending_rollups: &pending_rollups,
                        source_node_id: source_node_id.as_deref(),
                    },
                    UsageEventFlushState {
                        buffer: &mut buffer,
                        buffered_bytes: &mut buffered_bytes,
                        flush_count: &mut flush_count,
                        rollup_retry: &mut unused_retry,
                        flush_interval: config.flush_interval,
                        rollup_backlog: &mut rollup_backlog,
                    },
                    "shared usage journal flush failed",
                )
                .await;
                if buffer.is_empty() {
                    forced_flush = false;
                    permits.clear();
                    reservations.clear();
                    rollup_ready.notify_one();
                } else {
                    forced_flush = true;
                    // Failed writes retain the same bounded batch for retry.
                    std::thread::sleep(Duration::from_secs(1));
                }
            }
            if flush && buffer.is_empty() && !closing {
                // Keep byte-pressure notification until the queued batch arrives.
                // The sender may still be between budget admission and enqueue.
                forced_flush = budget.used() > 0;
            }
            if closing && buffer.is_empty() {
                break;
            }
        }
        budget.close();
    };
    let join = tokio::task::spawn_blocking(move || runtime.block_on(work));
    Arc::new(UsageEventFlusherHandle {
        admission,
        budget: flush_budget,
        shutdown_tx,
        join: Mutex::new(Some(join)),
        rollup_join: Mutex::new(Some(rollup_join)),
    })
}

fn append_usage_event_batch(
    buffer: &mut Vec<UsageEvent>,
    buffered_bytes: &mut usize,
    mut events: Vec<UsageEvent>,
) {
    *buffered_bytes =
        buffered_bytes.saturating_add(events.iter().map(estimate_usage_event_bytes).sum::<usize>());
    buffer.append(&mut events);
}

pub(crate) struct UsageEventFlusherHandle {
    admission: Arc<crate::usage_admission::UsageAdmission>,
    budget: Arc<crate::usage_budget::UsageBudget>,
    shutdown_tx: watch::Sender<bool>,
    join: Mutex<Option<JoinHandle<()>>>,
    rollup_join: Mutex<Option<JoinHandle<()>>>,
}

impl UsageEventFlusherHandle {
    pub(crate) async fn shutdown(&self) {
        self.admission.close();
        self.budget.flush.notify_one();
        self.admission.wait_idle().await;
        let _ = self.shutdown_tx.send(true);
        if let Some(join) = self.join.lock().await.take() {
            if let Err(err) = join.await {
                tracing::error!(
                    "llm access usage event flusher task failed during shutdown: {err}"
                );
            }
        }
        if let Some(join) = self.rollup_join.lock().await.take() {
            if let Err(error) = join.await {
                tracing::error!(%error, "usage rollup task failed");
            }
        }
    }
}

struct UsageEventFlushTargets<'a> {
    rollup_sink: &'a dyn UsageRollupBatchSink,
    analytics_sink: &'a dyn UsageEventSink,
    pending_rollups: &'a PendingUsageRollups,
    source_node_id: Option<&'a str>,
}

struct UsageEventFlushState<'a> {
    buffer: &'a mut Vec<UsageEvent>,
    buffered_bytes: &'a mut usize,
    flush_count: &'a mut u64,
    rollup_retry: &'a mut UsageRollupRetryState,
    flush_interval: Duration,
    rollup_backlog: &'a mut UsageRollupBacklog,
}

async fn flush_usage_event_buffer(
    targets: UsageEventFlushTargets<'_>,
    mut state: UsageEventFlushState<'_>,
    error_message: &'static str,
) {
    // Replay handles only compact, already-durable counters on a separate task.
    if state.buffer.is_empty() {
        state.rollup_retry.reenable_if_ready(Instant::now());
        flush_rollup_backlog(&targets, &mut state, error_message).await;
        return;
    }
    let rollup = match usage_rollup_batch_from_events(targets.source_node_id, state.buffer) {
        Ok(batch) => batch,
        Err(error) => {
            tracing::error!(%error, "aggregate usage batch");
            return;
        },
    };
    if let Err(error) = targets
        .analytics_sink
        .append_accounted_usage_events(state.buffer, &rollup)
        .await
    {
        tracing::error!(%error, count = state.buffer.len(), "{error_message}; retaining bounded batch for retry");
        return;
    }
    // The journal block contains this exact rollup ID as well as the payload.
    // If the process exits before publishing the compact backlog, the worker
    // replays that same delta from the journal, once by batch_id.
    // Payloads are written once. Remote errors only retry compact rollups.
    state.buffer.clear();
    *state.buffered_bytes = 0;
    *state.flush_count += 1;
    loop {
        match state
            .rollup_backlog
            .append_batches(std::slice::from_ref(&rollup))
        {
            Ok(()) => break,
            Err(error) => {
                tracing::error!(%error, batch_id = %rollup.batch_id, "persist usage rollup before replay");
                std::thread::sleep(Duration::from_secs(1));
            },
        }
    }
}

async fn flush_rollup_backlog(
    targets: &UsageEventFlushTargets<'_>,
    state: &mut UsageEventFlushState<'_>,
    error_message: &'static str,
) {
    let now = Instant::now();
    if state.rollup_retry.retry_suspended(now) {
        tracing::debug!(
            retry_after_ms = state
                .rollup_retry
                .retry_after(now)
                .map(|duration| duration.as_millis()),
            "skipping parked control rollup backlog while retry window is suspended"
        );
        return;
    }
    let claim = match state.rollup_backlog.claim_next() {
        Ok(Some(claim)) => claim,
        Ok(None) => return,
        Err(err) => {
            tracing::error!(
                flush_context = error_message,
                "failed to claim usage control rollup backlog: {err:#}"
            );
            return;
        },
    };
    let claim_path = claim.path().display().to_string();
    let batches = match state.rollup_backlog.read_claim(&claim) {
        Ok(batches) => batches,
        Err(err) => {
            match state.rollup_backlog.quarantine_claim(claim) {
                Ok(bad_path) => {
                    tracing::error!(
                        path = %claim_path,
                        bad_path = %bad_path.display(),
                        flush_context = error_message,
                        "quarantined unreadable usage control rollup backlog claim: {err:#}"
                    );
                },
                Err(quarantine_err) => {
                    tracing::error!(
                        path = %claim_path,
                        flush_context = error_message,
                        "failed to quarantine unreadable usage control rollup backlog claim after \
                         read failure: {quarantine_err:#}; original read error: {err:#}"
                    );
                },
            }
            return;
        },
    };
    let summary = usage_rollup_batches_log_summary(&batches);
    match targets
        .rollup_sink
        .apply_usage_rollup_batches(&batches)
        .await
    {
        Ok(report) => {
            if state.rollup_retry.record_success() {
                tracing::warn!(
                    path = %claim_path,
                    "parked usage rollup backlog write recovered; retry state reset"
                );
            }
            if let Err(err) = targets.pending_rollups.subtract_batches(&batches) {
                tracing::error!(
                    source_event_count = summary.source_event_count,
                    distinct_key_count = summary.distinct_key_count,
                    key_id_samples = ?summary.key_id_samples,
                    "persisted parked usage rollups but failed to clear pending usage rollups: \
                     {err:#}"
                );
            }
            if let Err(err) = state.rollup_backlog.complete_claim(claim) {
                tracing::error!(
                    path = %claim_path,
                    "applied usage control rollup backlog but failed to delete claim: {err:#}"
                );
            }
            tracing::debug!(
                path = %claim_path,
                applied_batch_count = report.applied_batch_count,
                already_applied_batch_count = report.already_applied_batch_count,
                delta_count = report.delta_count,
                missing_key_delta_count = report.missing_key_delta_count,
                source_event_count = summary.source_event_count,
                distinct_key_count = summary.distinct_key_count,
                key_id_samples = ?summary.key_id_samples,
                "parked control rollup backlog recovered and persisted"
            );
        },
        Err(err) => {
            if is_deterministic_rollup_apply_error(&err) {
                match state.rollup_backlog.quarantine_claim(claim) {
                    Ok(bad_path) => {
                        if let Err(clear_err) = targets.pending_rollups.subtract_batches(&batches) {
                            tracing::error!(
                                path = %claim_path,
                                bad_path = %bad_path.display(),
                                source_event_count = summary.source_event_count,
                                distinct_key_count = summary.distinct_key_count,
                                key_id_samples = ?summary.key_id_samples,
                                batch_id_samples = ?summary.batch_id_samples,
                                flush_context = error_message,
                                "quarantined poison control rollup backlog but failed to clear \
                                 pending usage rollups: {clear_err:#}"
                            );
                        }
                        tracing::error!(
                            path = %claim_path,
                            bad_path = %bad_path.display(),
                            source_event_count = summary.source_event_count,
                            distinct_key_count = summary.distinct_key_count,
                            key_id_samples = ?summary.key_id_samples,
                            batch_id_samples = ?summary.batch_id_samples,
                            flush_context = error_message,
                            "quarantined poison control rollup backlog after deterministic apply \
                             failure: {err:#}"
                        );
                    },
                    Err(quarantine_err) => {
                        tracing::error!(
                            path = %claim_path,
                            source_event_count = summary.source_event_count,
                            distinct_key_count = summary.distinct_key_count,
                            key_id_samples = ?summary.key_id_samples,
                            batch_id_samples = ?summary.batch_id_samples,
                            flush_context = error_message,
                            "failed to quarantine poison control rollup backlog after deterministic \
                             apply failure: {quarantine_err:#}; original apply error: {err:#}"
                        );
                    },
                }
                return;
            }
            let failure = state
                .rollup_retry
                .record_failure(Instant::now(), state.flush_interval);
            let context = if failure.retry_suspended {
                "parked control rollup retry reached max attempts; durable backlog remains on disk \
                 and will retry after backoff"
            } else {
                "parked control rollup retry failed"
            };
            tracing::error!(
                path = %claim_path,
                attempt = failure.attempt,
                max_attempts = USAGE_EVENT_ROLLUP_MAX_ATTEMPTS,
                retry_suspended = failure.retry_suspended,
                retry_after_ms = failure.retry_after.map(|duration| duration.as_millis()),
                source_event_count = summary.source_event_count,
                distinct_key_count = summary.distinct_key_count,
                key_id_samples = ?summary.key_id_samples,
                batch_id_samples = ?summary.batch_id_samples,
                flush_context = error_message,
                "usage control rollup failed: {}: {:#}",
                context,
                err
            );
            if let Err(restore_err) = state.rollup_backlog.restore_claim(claim) {
                tracing::error!(
                    path = %claim_path,
                    "failed to restore usage control rollup backlog claim after apply failure: \
                     {restore_err:#}"
                );
            }
        },
    }
}

fn is_deterministic_rollup_apply_error(err: &anyhow::Error) -> bool {
    err.downcast_ref::<UsageRollupDigestMismatch>().is_some()
}

#[derive(Debug, Default)]
struct UsageRollupBatchLogSummary {
    source_event_count: u64,
    distinct_key_count: usize,
    key_id_samples: Vec<String>,
    batch_id_samples: Vec<String>,
}

fn usage_rollup_batches_log_summary(batches: &[UsageRollupBatch]) -> UsageRollupBatchLogSummary {
    let mut summary = UsageRollupBatchLogSummary::default();
    let mut distinct_key_ids = HashSet::<&str>::new();
    for batch in batches {
        summary.source_event_count = summary
            .source_event_count
            .saturating_add(batch.source_event_count);
        push_unique_sample(&mut summary.batch_id_samples, &batch.batch_id);
        for delta in &batch.deltas {
            distinct_key_ids.insert(delta.key_id.as_str());
            push_unique_sample(&mut summary.key_id_samples, &delta.key_id);
        }
    }
    summary.distinct_key_count = distinct_key_ids.len();
    summary
}

fn usage_rollup_batch_from_events(
    source_node_id: Option<&str>,
    events: &[UsageEvent],
) -> anyhow::Result<UsageRollupBatch> {
    UsageRollupBatch::from_usage_events(
        format!("usage-rollup-{}", uuid::Uuid::new_v4()),
        source_node_id.map(str::to_string),
        now_ms(),
        events,
    )
}

fn push_unique_sample(samples: &mut Vec<String>, value: &str) {
    if samples.len() >= USAGE_EVENT_LOG_SAMPLE_LIMIT || samples.iter().any(|sample| sample == value)
    {
        return;
    }
    samples.push(value.to_string());
}

#[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
struct RecordingAdminConfigStore {
    admin_config_store: Arc<dyn AdminConfigStore>,
    runtime_config: Arc<RwLock<AdminRuntimeConfig>>,
    budget: Arc<crate::usage_budget::UsageBudget>,
}

#[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
#[async_trait]
impl AdminConfigStore for RecordingAdminConfigStore {
    async fn bootstrap_codex_turn_state_proxy_group(
        &self,
        available_proxy_ids: &[String],
    ) -> anyhow::Result<bool> {
        let changed = self
            .admin_config_store
            .bootstrap_codex_turn_state_proxy_group(available_proxy_ids)
            .await?;
        // Another node may have initialized the group first. Refresh this
        // wrapper's snapshot even when the underlying write was a no-op.
        let current = self.admin_config_store.get_admin_runtime_config().await?;
        *self
            .runtime_config
            .write()
            .expect("llm access runtime config lock poisoned") = current;
        self.budget.flush.notify_one();
        Ok(changed)
    }

    async fn get_admin_runtime_config(&self) -> anyhow::Result<AdminRuntimeConfig> {
        Ok(self
            .runtime_config
            .read()
            .expect("llm access runtime config lock poisoned")
            .clone())
    }

    async fn update_admin_runtime_config(
        &self,
        config: AdminRuntimeConfig,
    ) -> anyhow::Result<AdminRuntimeConfig> {
        let updated = self
            .admin_config_store
            .update_admin_runtime_config(config)
            .await?;
        *self
            .runtime_config
            .write()
            .expect("llm access runtime config lock poisoned") = updated.clone();
        self.budget.flush.notify_one();
        Ok(updated)
    }
}

#[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
struct UsageAccountingControlStore {
    control_store: Arc<dyn ControlStore>,
    usage_accounting: Arc<UsageAccounting>,
}

#[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
impl UsageAccountingControlStore {
    fn new(control_store: Arc<dyn ControlStore>, usage_accounting: Arc<UsageAccounting>) -> Self {
        Self {
            control_store,
            usage_accounting,
        }
    }
}

#[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
#[async_trait]
impl ControlStore for UsageAccountingControlStore {
    fn reserve_usage_request(
        &self,
        bytes: usize,
    ) -> anyhow::Result<Option<Arc<dyn llm_access_core::store::UsageRequestLease>>> {
        self.usage_accounting.reserve_request(bytes).map(Some)
    }
    async fn reserve_usage_request_wait(
        &self,
        bytes: usize,
    ) -> anyhow::Result<Option<Arc<dyn llm_access_core::store::UsageRequestLease>>> {
        self.usage_accounting
            .reserve_request_wait(bytes)
            .await
            .map(Some)
    }
    async fn apply_usage_rollup_reserved(
        &self,
        event: UsageEvent,
        lease: Option<Arc<dyn llm_access_core::store::UsageRequestLease>>,
    ) -> anyhow::Result<()> {
        self.usage_accounting
            .enqueue_reserved(vec![event], lease)
            .await
    }

    async fn load_codex_session_snapshots(
        &self,
    ) -> anyhow::Result<Vec<llm_access_core::store::CodexSessionSnapshot>> {
        self.control_store.load_codex_session_snapshots().await
    }
    async fn save_codex_session_snapshots(
        &self,
        snapshots: &[llm_access_core::store::CodexSessionSnapshot],
    ) -> anyhow::Result<()> {
        self.control_store
            .save_codex_session_snapshots(snapshots)
            .await
    }

    async fn authenticate_bearer_secret(
        &self,
        secret: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        Ok(self
            .control_store
            .authenticate_bearer_secret(secret)
            .await?
            .map(|key| self.usage_accounting.overlay_authenticated_key(key)))
    }

    async fn apply_usage_rollup(&self, event: &UsageEvent) -> anyhow::Result<()> {
        self.usage_accounting.append_usage_event(event).await
    }

    async fn apply_usage_rollup_owned(&self, event: UsageEvent) -> anyhow::Result<()> {
        self.usage_accounting
            .append_usage_events_owned(vec![event])
            .await
    }

    async fn record_codex_image_key_usage(
        &self,
        key_id: &str,
        usage_tokens: Option<u64>,
        used_at_ms: i64,
    ) -> anyhow::Result<()> {
        self.control_store
            .record_codex_image_key_usage(key_id, usage_tokens, used_at_ms)
            .await
    }

    async fn record_anthropic_upstream_channel_usage(
        &self,
        channel_name: &str,
        delta: llm_access_core::store::AnthropicUpstreamChannelUsageDelta,
    ) -> anyhow::Result<()> {
        self.control_store
            .record_anthropic_upstream_channel_usage(channel_name, delta)
            .await
    }

    async fn record_anthropic_upstream_channel_error(
        &self,
        channel_name: &str,
        error: &str,
        occurred_at_ms: i64,
    ) -> anyhow::Result<()> {
        self.control_store
            .record_anthropic_upstream_channel_error(channel_name, error, occurred_at_ms)
            .await
    }
}

#[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
struct UsageAccountingAdminKeyStore {
    admin_key_store: Arc<dyn AdminKeyStore>,
    usage_accounting: Arc<UsageAccounting>,
}

#[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
#[async_trait]
impl AdminKeyStore for UsageAccountingAdminKeyStore {
    async fn list_admin_keys(&self) -> anyhow::Result<Vec<AdminKey>> {
        Ok(self
            .admin_key_store
            .list_admin_keys()
            .await?
            .into_iter()
            .map(|key| self.usage_accounting.overlay_admin_key(key))
            .collect())
    }

    async fn get_admin_key(&self, key_id: &str) -> anyhow::Result<Option<AdminKey>> {
        Ok(self
            .admin_key_store
            .get_admin_key(key_id)
            .await?
            .map(|key| self.usage_accounting.overlay_admin_key(key)))
    }

    async fn list_admin_keys_page(
        &self,
        provider_type: Option<&str>,
        page: AdminPageRequest,
    ) -> anyhow::Result<AdminKeysPage> {
        let mut page = self
            .admin_key_store
            .list_admin_keys_page(provider_type, page)
            .await?;
        page.keys = page
            .keys
            .into_iter()
            .map(|key| self.usage_accounting.overlay_admin_key(key))
            .collect();
        Ok(page)
    }

    async fn find_admin_key_referencing_account_group(
        &self,
        provider_type: &str,
        group_id: &str,
    ) -> anyhow::Result<Option<AdminKey>> {
        Ok(self
            .admin_key_store
            .find_admin_key_referencing_account_group(provider_type, group_id)
            .await?
            .map(|key| self.usage_accounting.overlay_admin_key(key)))
    }

    async fn create_admin_key(&self, key: NewAdminKey) -> anyhow::Result<AdminKey> {
        self.admin_key_store.create_admin_key(key).await
    }

    async fn patch_admin_key(
        &self,
        key_id: &str,
        patch: AdminKeyPatch,
    ) -> anyhow::Result<Option<AdminKey>> {
        Ok(self
            .admin_key_store
            .patch_admin_key(key_id, patch)
            .await?
            .map(|key| self.usage_accounting.overlay_admin_key(key)))
    }

    async fn delete_admin_key(&self, key_id: &str) -> anyhow::Result<Option<AdminKey>> {
        self.admin_key_store.delete_admin_key(key_id).await
    }
}

#[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
struct UsageAccountingPublicAccessStore {
    public_access_store: Arc<dyn PublicAccessStore>,
    usage_accounting: Arc<UsageAccounting>,
}

#[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
#[async_trait]
impl PublicAccessStore for UsageAccountingPublicAccessStore {
    async fn auth_cache_ttl_seconds(&self) -> anyhow::Result<u64> {
        self.public_access_store.auth_cache_ttl_seconds().await
    }

    async fn list_public_access_keys(&self) -> anyhow::Result<Vec<PublicAccessKey>> {
        Ok(self
            .public_access_store
            .list_public_access_keys()
            .await?
            .into_iter()
            .map(|key| self.usage_accounting.overlay_public_access_key(key))
            .collect())
    }
}

#[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
struct UsageAccountingPublicUsageStore {
    public_usage_store: Arc<dyn PublicUsageStore>,
    usage_accounting: Arc<UsageAccounting>,
}

#[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
#[async_trait]
impl PublicUsageStore for UsageAccountingPublicUsageStore {
    async fn get_public_usage_key_by_secret(
        &self,
        secret: &str,
    ) -> anyhow::Result<Option<PublicUsageLookupKey>> {
        Ok(self
            .public_usage_store
            .get_public_usage_key_by_secret(secret)
            .await?
            .map(|key| self.usage_accounting.overlay_public_usage_key(key)))
    }
}

/// Validate and prepare the persistent state root before storage is opened.
pub fn validate_state_root(config: &StorageConfig) -> anyhow::Result<()> {
    let metadata = std::fs::metadata(&config.state_root).with_context(|| {
        format!("state root `{}` is not accessible", config.state_root.display())
    })?;
    if !metadata.is_dir() {
        return Err(anyhow!("state root `{}` is not a directory", config.state_root.display()));
    }
    validate_usage_journal_dir(&config.usage_journal_dir)?;
    for dir in [
        &config.kiro_auths_dir,
        &config.codex_auths_dir,
        &config.logs_dir,
        &config.usage_journal_dir,
    ] {
        std::fs::create_dir_all(dir)
            .with_context(|| format!("failed to create `{}`", dir.display()))?;
    }
    Ok(())
}

/// Validate the minimal worker state used by the usage journal consumer.
pub fn validate_usage_worker_state_root(config: &StorageConfig) -> anyhow::Result<()> {
    let metadata = std::fs::metadata(&config.state_root).with_context(|| {
        format!("state root `{}` is not accessible", config.state_root.display())
    })?;
    if !metadata.is_dir() {
        return Err(anyhow!("state root `{}` is not a directory", config.state_root.display()));
    }
    validate_usage_journal_dir(&config.usage_journal_dir)?;
    std::fs::create_dir_all(&config.usage_journal_dir).with_context(|| {
        format!("failed to create usage journal dir `{}`", config.usage_journal_dir.display())
    })?;
    Ok(())
}

fn validate_usage_journal_dir(path: &std::path::Path) -> anyhow::Result<()> {
    for shared_root in
        [std::path::Path::new("/mnt/llm-access"), std::path::Path::new("/mnt/llm-access-usage")]
    {
        if path.starts_with(shared_root) {
            anyhow::bail!(
                "usage journal dir `{}` must stay on local disk, not under shared mount `{}`",
                path.display(),
                shared_root.display()
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    use std::{
        sync::{Arc, RwLock},
        time::{Duration, Instant},
    };

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    use llm_access_core::{
        provider::{ProtocolFamily, ProviderType},
        store::{
            AdminRuntimeConfig, AnthropicUpstreamChannelUsageDelta, AuthenticatedKey, ControlStore,
            KeyUsageRollupDelta, UsageEventSink, UsageRollupApplyReport, UsageRollupBatch,
            UsageRollupBatchSink, UsageRollupDigestMismatch,
        },
        usage::UsageEvent,
    };
    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    use tokio::sync::Mutex;

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn recording_config_bootstrap_forwards_and_refreshes_local_and_peer_changes() {
        use llm_access_core::store::{AdminConfigStore, ProxyGroup};

        struct BootstrapStore {
            config: Mutex<AdminRuntimeConfig>,
        }
        #[async_trait::async_trait]
        impl AdminConfigStore for BootstrapStore {
            async fn get_admin_runtime_config(&self) -> anyhow::Result<AdminRuntimeConfig> {
                Ok(self.config.lock().await.clone())
            }
            async fn update_admin_runtime_config(
                &self,
                config: AdminRuntimeConfig,
            ) -> anyhow::Result<AdminRuntimeConfig> {
                *self.config.lock().await = config.clone();
                Ok(config)
            }
            async fn bootstrap_codex_turn_state_proxy_group(
                &self,
                available: &[String],
            ) -> anyhow::Result<bool> {
                anyhow::ensure!(available == ["bound-proxy"], "unexpected proxy inventory");
                let mut config = self.config.lock().await;
                if !config.proxy_groups.is_empty() {
                    return Ok(false);
                }
                config.proxy_groups.push(ProxyGroup {
                    id: "default".into(),
                    name: "Default".into(),
                    enabled: true,
                    proxy_config_ids: available.to_vec(),
                    proxy_weights: Default::default(),
                });
                config.codex_turn_state.proxy_group_id = Some("default".into());
                Ok(true)
            }
        }

        let store = Arc::new(BootstrapStore {
            config: Mutex::new(AdminRuntimeConfig::default()),
        });
        for expected_write in [true, false] {
            let wrapper = super::RecordingAdminConfigStore {
                admin_config_store: store.clone(),
                budget: Arc::default(),
                runtime_config: Arc::new(RwLock::new(AdminRuntimeConfig::default())),
            };
            assert_eq!(
                wrapper
                    .bootstrap_codex_turn_state_proxy_group(&["bound-proxy".into()])
                    .await
                    .expect("bootstrap"),
                expected_write
            );
            let cached = wrapper
                .get_admin_runtime_config()
                .await
                .expect("cached config");
            assert_eq!(cached.codex_turn_state.proxy_group_id.as_deref(), Some("default"));
            assert_eq!(cached.proxy_groups[0].proxy_config_ids, ["bound-proxy"]);
            assert!(wrapper
                .bootstrap_codex_turn_state_proxy_group(&[])
                .await
                .is_err());
            assert_eq!(
                wrapper
                    .get_admin_runtime_config()
                    .await
                    .expect("preserved config")
                    .proxy_groups,
                cached.proxy_groups
            );
        }
    }

    fn temp_storage_config(name: &str) -> crate::config::StorageConfig {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock")
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("llm-access-{name}-{}-{unique}", std::process::id()));
        crate::config::StorageConfig {
            state_root: root.clone(),
            node_identity: None,
            control_store: crate::config::ControlStoreConfig {
                database_url_env: "LLM_ACCESS_CONTROL_DATABASE_URL".to_string(),
            },
            request_cache: None,
            duckdb: root.join("analytics/usage.duckdb"),
            usage_journal_dir: root.join("usage-journal"),
            duckdb_tiered: None,
            kiro_auths_dir: root.join("auths/kiro"),
            codex_auths_dir: root.join("auths/codex"),
            logs_dir: root.join("logs"),
        }
    }

    #[test]
    fn validate_state_root_creates_expected_subdirectories() {
        let config = temp_storage_config("state-root");
        let root = config.state_root.clone();
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("create root");

        super::validate_state_root(&config).expect("validate root");

        assert!(config.kiro_auths_dir.is_dir());
        assert!(config.codex_auths_dir.is_dir());
        assert!(config.logs_dir.is_dir());
        assert!(config.usage_journal_dir.is_dir());
        std::fs::remove_dir_all(&root).expect("cleanup");
    }

    #[test]
    fn validate_state_root_rejects_usage_journal_under_control_mount() {
        let mut config = temp_storage_config("state-root-shared-journal");
        let root = config.state_root.clone();
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("create root");
        config.usage_journal_dir = std::path::PathBuf::from("/mnt/llm-access/usage-journal");

        let err = super::validate_state_root(&config).expect_err("shared journal must fail");
        assert!(err
            .to_string()
            .contains("usage journal dir `/mnt/llm-access/usage-journal` must stay on local disk"));

        std::fs::remove_dir_all(&root).expect("cleanup");
    }

    #[test]
    fn validate_usage_worker_state_root_rejects_usage_journal_under_usage_mount() {
        let mut config = temp_storage_config("worker-state-root-shared-journal");
        let root = config.state_root.clone();
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("create root");
        config.usage_journal_dir = std::path::PathBuf::from("/mnt/llm-access-usage/usage-journal");

        let err = super::validate_usage_worker_state_root(&config)
            .expect_err("shared usage journal must fail");
        assert!(err.to_string().contains(
            "usage journal dir `/mnt/llm-access-usage/usage-journal` must stay on local disk"
        ));

        std::fs::remove_dir_all(&root).expect("cleanup");
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[derive(Default)]
    struct RecordingUsageEventSink {
        batches: Mutex<Vec<Vec<String>>>,
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[async_trait::async_trait]
    impl UsageEventSink for RecordingUsageEventSink {
        async fn append_usage_event(&self, event: &UsageEvent) -> anyhow::Result<()> {
            self.append_usage_events(std::slice::from_ref(event)).await
        }

        async fn append_usage_events(&self, events: &[UsageEvent]) -> anyhow::Result<()> {
            self.batches
                .lock()
                .await
                .push(events.iter().map(|event| event.event_id.clone()).collect());
            Ok(())
        }
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[derive(Default)]
    struct FailingUsageEventSink {
        attempts: Mutex<usize>,
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[async_trait::async_trait]
    impl UsageEventSink for FailingUsageEventSink {
        async fn append_usage_event(&self, event: &UsageEvent) -> anyhow::Result<()> {
            self.append_usage_events(std::slice::from_ref(event)).await
        }

        async fn append_usage_events(&self, _events: &[UsageEvent]) -> anyhow::Result<()> {
            *self.attempts.lock().await += 1;
            anyhow::bail!("analytics sink unavailable")
        }
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[derive(Default)]
    struct RecordingUsageRollupSink {
        batches: Mutex<Vec<Vec<String>>>,
        pruned_before_ms: Mutex<Vec<i64>>,
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[async_trait::async_trait]
    impl UsageRollupBatchSink for RecordingUsageRollupSink {
        async fn apply_usage_rollup_batches(
            &self,
            batches: &[UsageRollupBatch],
        ) -> anyhow::Result<UsageRollupApplyReport> {
            self.batches
                .lock()
                .await
                .push(batches.iter().map(|batch| batch.batch_id.clone()).collect());
            Ok(UsageRollupApplyReport {
                applied_batch_count: batches.len(),
                delta_count: batches.iter().map(|batch| batch.deltas.len()).sum(),
                ..UsageRollupApplyReport::default()
            })
        }

        async fn prune_usage_rollup_batch_markers(
            &self,
            applied_before_ms: i64,
        ) -> anyhow::Result<u64> {
            self.pruned_before_ms.lock().await.push(applied_before_ms);
            Ok(0)
        }
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[derive(Default)]
    struct FailingUsageRollupSink {
        attempts: Mutex<usize>,
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[async_trait::async_trait]
    impl UsageRollupBatchSink for FailingUsageRollupSink {
        async fn apply_usage_rollup_batches(
            &self,
            _batches: &[UsageRollupBatch],
        ) -> anyhow::Result<UsageRollupApplyReport> {
            *self.attempts.lock().await += 1;
            anyhow::bail!("rollup sink unavailable")
        }
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[derive(Default)]
    struct DigestMismatchUsageRollupSink {
        attempts: Mutex<usize>,
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[async_trait::async_trait]
    impl UsageRollupBatchSink for DigestMismatchUsageRollupSink {
        async fn apply_usage_rollup_batches(
            &self,
            batches: &[UsageRollupBatch],
        ) -> anyhow::Result<UsageRollupApplyReport> {
            *self.attempts.lock().await += 1;
            let batch_id = batches
                .first()
                .map(|batch| batch.batch_id.clone())
                .unwrap_or_else(|| "unknown".to_string());
            Err(UsageRollupDigestMismatch {
                batch_id,
            }
            .into())
        }
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    struct RecoveringUsageRollupSink {
        fail_remaining: Mutex<usize>,
        attempts: Mutex<usize>,
        batches: Mutex<Vec<Vec<String>>>,
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    impl RecoveringUsageRollupSink {
        fn new(failures: usize) -> Self {
            Self {
                fail_remaining: Mutex::new(failures),
                attempts: Mutex::new(0),
                batches: Mutex::new(Vec::new()),
            }
        }
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[async_trait::async_trait]
    impl UsageRollupBatchSink for RecoveringUsageRollupSink {
        async fn apply_usage_rollup_batches(
            &self,
            batches: &[UsageRollupBatch],
        ) -> anyhow::Result<UsageRollupApplyReport> {
            *self.attempts.lock().await += 1;
            let mut fail_remaining = self.fail_remaining.lock().await;
            if *fail_remaining > 0 {
                *fail_remaining -= 1;
                anyhow::bail!("rollup sink temporarily unavailable");
            }
            drop(fail_remaining);
            self.batches
                .lock()
                .await
                .push(batches.iter().map(|batch| batch.batch_id.clone()).collect());
            Ok(UsageRollupApplyReport {
                applied_batch_count: batches.len(),
                delta_count: batches.iter().map(|batch| batch.deltas.len()).sum(),
                ..UsageRollupApplyReport::default()
            })
        }
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    struct StaticControlStore {
        key: AuthenticatedKey,
        anthropic_channel_usage: Arc<Mutex<Vec<(String, AnthropicUpstreamChannelUsageDelta)>>>,
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[async_trait::async_trait]
    impl ControlStore for StaticControlStore {
        async fn load_codex_session_snapshots(
            &self,
        ) -> anyhow::Result<Vec<llm_access_core::store::CodexSessionSnapshot>> {
            Ok(Vec::new())
        }
        async fn save_codex_session_snapshots(
            &self,
            snapshots: &[llm_access_core::store::CodexSessionSnapshot],
        ) -> anyhow::Result<()> {
            let _ = snapshots;
            Ok(())
        }

        async fn authenticate_bearer_secret(
            &self,
            secret: &str,
        ) -> anyhow::Result<Option<AuthenticatedKey>> {
            Ok((secret == "secret").then(|| self.key.clone()))
        }

        async fn apply_usage_rollup(&self, _event: &UsageEvent) -> anyhow::Result<()> {
            anyhow::bail!("usage rollups must be persisted by the accounting flusher")
        }

        async fn record_codex_image_key_usage(
            &self,
            _key_id: &str,
            _usage_tokens: Option<u64>,
            _used_at_ms: i64,
        ) -> anyhow::Result<()> {
            Ok(())
        }

        async fn record_anthropic_upstream_channel_usage(
            &self,
            channel_name: &str,
            delta: AnthropicUpstreamChannelUsageDelta,
        ) -> anyhow::Result<()> {
            self.anthropic_channel_usage
                .lock()
                .await
                .push((channel_name.to_string(), delta));
            Ok(())
        }
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    fn sample_usage_event(event_id: &str) -> UsageEvent {
        UsageEvent {
            event_id: event_id.to_string(),
            created_at_ms: 1_700_000_000_000,
            provider_type: ProviderType::Kiro,
            protocol_family: ProtocolFamily::Anthropic,
            key_id: "key-runtime".to_string(),
            key_name: "runtime".to_string(),
            account_name: Some("account".to_string()),
            account_group_id_at_event: Some("group".to_string()),
            route_strategy_at_event: None,
            request_method: "POST".to_string(),
            request_url: "/cc/v1/messages".to_string(),
            endpoint: "/cc/v1/messages".to_string(),
            model: Some("claude-sonnet-4-5".to_string()),
            mapped_model: Some("claude-sonnet-4-5".to_string()),
            status_code: 200,
            request_body_bytes: Some(128),
            quota_failover_count: 0,
            retry: Default::default(),
            routing_diagnostics_json: None,
            input_uncached_tokens: 10,
            input_cached_tokens: 0,
            output_tokens: 2,
            billable_tokens: 12,
            credit_usage: None,
            usage_missing: false,
            credit_usage_missing: false,
            client_ip: "127.0.0.1".to_string(),
            ip_region: "local".to_string(),
            request_headers_json: "{}".to_string(),
            upstream_request: Default::default(),
            last_message_content: Some("hello".to_string()),
            client_request_body_json: None,
            upstream_request_body_json: None,
            full_request_json: None,
            error_message: None,
            error_body: None,
            error_class: None,
            session_blocked: false,
            response_image_count: None,
            response_body: None,
            timing: llm_access_core::usage::UsageTiming {
                latency_ms: Some(20),
                ..llm_access_core::usage::UsageTiming::default()
            },
            stream: llm_access_core::usage::UsageStreamDetails::default(),
        }
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    async fn wait_for_recorded_batches(sink: &RecordingUsageEventSink, expected: usize) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if sink.batches.lock().await.len() >= expected {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("usage event batch was not flushed");
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    async fn wait_for_recorded_rollup_batches(sink: &RecordingUsageRollupSink, expected: usize) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if sink.batches.lock().await.len() >= expected {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("usage rollup batch was not flushed");
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    fn test_journal_sink() -> (tempfile::TempDir, Arc<crate::usage_journal::JournalUsageEventSink>)
    {
        let root = tempfile::tempdir().expect("tempdir");
        let sink = Arc::new(
            crate::usage_journal::JournalUsageEventSink::open_for_tests(root.path().to_path_buf())
                .expect("journal sink"),
        );
        (root, sink)
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    fn test_rollup_backlog() -> (tempfile::TempDir, super::UsageRollupBacklog) {
        let root = tempfile::tempdir().expect("tempdir");
        let backlog = super::UsageRollupBacklog::open_for_tests(root.path().to_path_buf())
            .expect("rollup backlog");
        (root, backlog)
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[test]
    fn pending_rollups_restores_previous_last_used_after_newer_batch_subtract() {
        let pending_rollups = super::PendingUsageRollups::default();
        let older = UsageRollupBatch {
            batch_id: "older".to_string(),
            source_node_id: Some("node-test".to_string()),
            created_at_ms: 1_700_000_000_000,
            source_event_count: 1,
            deltas: vec![KeyUsageRollupDelta {
                key_id: "key-runtime".to_string(),
                input_uncached_tokens: 10,
                input_cached_tokens: 0,
                output_tokens: 2,
                billable_tokens: 12,
                credit_total: 0.0,
                credit_missing_events: 0,
                last_used_at_ms: Some(1_700_000_000_000),
            }],
            last_used_at_ms_counts: Vec::new(),
            account_model_deltas: Vec::new(),
        };
        let newer = UsageRollupBatch {
            batch_id: "newer".to_string(),
            source_node_id: Some("node-test".to_string()),
            created_at_ms: 1_700_000_001_000,
            source_event_count: 1,
            deltas: vec![KeyUsageRollupDelta {
                key_id: "key-runtime".to_string(),
                input_uncached_tokens: 20,
                input_cached_tokens: 0,
                output_tokens: 4,
                billable_tokens: 24,
                credit_total: 0.0,
                credit_missing_events: 0,
                last_used_at_ms: Some(1_700_000_001_000),
            }],
            last_used_at_ms_counts: Vec::new(),
            account_model_deltas: Vec::new(),
        };

        pending_rollups.add_batch(&older).expect("add older");
        pending_rollups.add_batch(&newer).expect("add newer");
        pending_rollups
            .subtract_batch(&newer)
            .expect("subtract newer");

        assert_eq!(
            pending_rollups
                .delta_for_key("key-runtime")
                .expect("pending delta")
                .last_used_at_ms,
            Some(1_700_000_000_000)
        );
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[test]
    fn pending_rollups_subtracts_all_last_used_timestamps_in_aggregated_batch() {
        let pending_rollups = super::PendingUsageRollups::default();
        let mut older = sample_usage_event("evt-last-used-older");
        older.created_at_ms = 1_700_000_000_000;
        older.input_uncached_tokens = 10;
        older.billable_tokens = 10;
        let mut newer = sample_usage_event("evt-last-used-newer");
        newer.created_at_ms = 1_700_000_001_000;
        newer.input_uncached_tokens = 20;
        newer.billable_tokens = 20;
        let events = vec![older, newer];
        let applied_batch = UsageRollupBatch::from_usage_events(
            "combined".to_string(),
            Some("node-test".to_string()),
            1_700_000_002_000,
            &events,
        )
        .expect("aggregate combined rollup batch");

        pending_rollups
            .add_events(std::slice::from_ref(&events[0]))
            .expect("add older event");
        pending_rollups
            .add_events(std::slice::from_ref(&events[1]))
            .expect("add newer event");
        pending_rollups
            .subtract_batch(&applied_batch)
            .expect("subtract combined batch");

        assert_eq!(pending_rollups.delta_for_key("key-runtime"), None);
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    fn sample_authenticated_key() -> AuthenticatedKey {
        AuthenticatedKey {
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            key_id: "key-runtime".to_string(),
            key_name: "runtime".to_string(),
            provider_type: "kiro".to_string(),
            protocol_family: "anthropic".to_string(),
            status: "active".to_string(),
            quota_billable_limit: 100,
            billable_tokens_used: 5,
            moderation_fallback_enabled: false,
            codex_fallback: Default::default(),
            cursor_cache_hit_rate_bps: 0,
            reasoning_effort: Default::default(),
            reasoning_mode: Default::default(),
            codex_responses_lite_enabled: true,
            codex_turn_state_enabled: true,
            codex_strip_encrypted_content: false,
            codex_full_request_logging_enabled: false,
            codex_account_rpm_exempt: false,
            kiro_thinking_guard_enabled: false,
            kiro_context_compaction_enabled: false,
        }
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn failed_journal_flush_retains_events_and_does_not_publish_rollups() {
        let rollup_sink = RecordingUsageRollupSink::default();
        let analytics_sink = FailingUsageEventSink::default();
        let pending_rollups = super::PendingUsageRollups::default();
        let (_backlog_root, mut rollup_backlog) = test_rollup_backlog();
        let mut buffer = vec![sample_usage_event("evt-1"), sample_usage_event("evt-2")];
        pending_rollups
            .add_events(&buffer)
            .expect("add pending rollups");
        let mut buffered_bytes = buffer
            .iter()
            .map(super::estimate_usage_event_bytes)
            .sum::<usize>();
        let mut flush_count = 0u64;
        let mut rollup_retry = super::UsageRollupRetryState::default();

        super::flush_usage_event_buffer(
            super::UsageEventFlushTargets {
                rollup_sink: &rollup_sink,
                analytics_sink: &analytics_sink,
                pending_rollups: &pending_rollups,
                source_node_id: Some("node-test"),
            },
            super::UsageEventFlushState {
                buffer: &mut buffer,
                buffered_bytes: &mut buffered_bytes,
                flush_count: &mut flush_count,
                rollup_retry: &mut rollup_retry,
                flush_interval: Duration::from_secs(1),
                rollup_backlog: &mut rollup_backlog,
            },
            "usage event batch flush failed",
        )
        .await;

        assert_eq!(buffer.len(), 2);
        assert!(buffered_bytes > 0);
        assert_eq!(flush_count, 0);
        assert_eq!(*analytics_sink.attempts.lock().await, 1);
        assert!(rollup_sink.batches.lock().await.is_empty());
        assert!(pending_rollups.delta_for_key("key-runtime").is_some());
        assert_eq!(rollup_backlog.sealed_file_count().expect("sealed"), 0);
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[test]
    fn usage_buffer_counts_response_and_error_payloads() {
        let mut event = sample_usage_event("evt-large-response");
        let before = super::estimate_usage_event_bytes(&event);
        event.response_body = Some("r".repeat(1024 * 1024));
        event.error_body = Some("e".repeat(512 * 1024));
        assert_eq!(super::estimate_usage_event_bytes(&event) - before, 1536 * 1024);
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn failure_bodies_are_removed_before_budget_and_disk_write() {
        #[derive(Debug, Default)]
        struct ObservedLease(std::sync::atomic::AtomicUsize);
        impl llm_access_core::store::UsageRequestLease for ObservedLease {
            fn account_payload_bytes(&self, bytes: usize) {
                self.0.store(bytes, std::sync::atomic::Ordering::SeqCst);
            }
        }
        for status in [403, 429, 503] {
            let (journal_root, journal) = test_journal_sink();
            let (_backlog_root, backlog) = test_rollup_backlog();
            let (sink, handle) = super::UsageAccounting::new(
                Arc::new(RecordingUsageRollupSink::default()),
                journal.clone(),
                journal,
                Arc::new(RwLock::new(AdminRuntimeConfig::default())),
                backlog,
                super::PendingUsageRollups::default(),
                None,
            )
            .expect("accounting");
            let mut event = sample_usage_event("quota-request");
            event.status_code = status;
            event.error_class = Some("moderation_fallback_upstream".into());
            event.error_body = Some(r#"{"error":{"code":"insufficient_user_quota"}}"#.into());
            event.client_request_body_json = Some("q".repeat(8 * 1024 * 1024).into());
            event.upstream_request_body_json = event.client_request_body_json.clone();
            event.full_request_json = event.client_request_body_json.clone();
            event.request_body_bytes = Some(8 * 1024 * 1024);
            if status != 403 {
                event.error_body = Some("error".repeat(256 * 1024));
                event.response_body = Some("response".repeat(256 * 1024));
            }
            let before = super::estimate_usage_event_bytes(&event);
            let lease = Arc::new(ObservedLease::default());
            sink.enqueue_reserved(vec![event], Some(lease.clone()))
                .await
                .expect("enqueue quota failure");
            let after = lease.0.load(std::sync::atomic::Ordering::SeqCst);
            assert!(before > 24 * 1024 * 1024);
            assert!(after < 16 * 1024, "body must not be charged before retention: {after}");
            handle.shutdown().await;
            let mut events = Vec::new();
            for directory in ["active", "sealed"] {
                for entry in std::fs::read_dir(journal_root.path().join(directory))
                    .expect("journal directory")
                {
                    events.extend(
                        llm_usage_journal::JournalPreviewReader::open(
                            &entry.expect("journal entry").path(),
                        )
                        .expect("journal reader")
                        .read_last_events(10)
                        .expect("persisted events")
                        .events,
                    );
                }
            }
            assert_eq!(events.len(), 1);
            let saved = events.pop().expect("quota usage event").into_usage_event();
            assert!(saved.client_request_body_json.is_none());
            assert!(saved.upstream_request_body_json.is_none());
            assert!(saved.full_request_json.is_none());
            assert!(saved.last_message_content.is_none());
            assert_eq!(saved.status_code, status);
            assert_eq!(saved.billable_tokens, 12);
            assert_eq!(saved.request_body_bytes, Some(8 * 1024 * 1024));
            if status == 403 {
                assert_eq!(
                    saved.error_body.as_deref(),
                    Some(r#"{"error":{"code":"insufficient_user_quota"}}"#)
                );
            } else {
                assert!(saved.error_body.is_none());
                assert!(saved.response_body.is_none());
            }
            println!(
                "HTTP {status} usage queue bytes: {before} -> {after}; persisted request bodies: 0"
            );
        }
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn usage_flusher_preserves_events_larger_than_flush_threshold() {
        let analytics_sink = Arc::new(RecordingUsageEventSink::default());
        let (_journal_root, journal_sink) = test_journal_sink();
        let (_backlog_root, rollup_backlog) = test_rollup_backlog();
        let (sink, handle) = super::UsageAccounting::new(
            Arc::new(RecordingUsageRollupSink::default()),
            journal_sink,
            analytics_sink.clone(),
            Arc::new(RwLock::new(AdminRuntimeConfig {
                usage_event_flush_max_buffer_bytes: 1024,
                ..AdminRuntimeConfig::default()
            })),
            rollup_backlog,
            super::PendingUsageRollups::default(),
            Some("node-test".to_string()),
        )
        .expect("accounting");
        let mut event = sample_usage_event("evt-over-threshold");
        event.response_body = Some("r".repeat(4096));
        sink.append_usage_events_owned(vec![event])
            .await
            .expect("enqueue");
        handle.shutdown().await;
        assert_eq!(analytics_sink.batches.lock().await.as_slice(), &[vec![
            "evt-over-threshold".to_string()
        ]]);
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn usage_flusher_stops_when_shutdown_handle_is_dropped() {
        let (_journal_root, journal_sink) = test_journal_sink();
        let (_backlog_root, rollup_backlog) = test_rollup_backlog();
        let (_sink, handle) = super::UsageAccounting::new(
            Arc::new(RecordingUsageRollupSink::default()),
            journal_sink,
            Arc::new(RecordingUsageEventSink::default()),
            Arc::new(RwLock::new(AdminRuntimeConfig::default())),
            rollup_backlog,
            super::PendingUsageRollups::default(),
            Some("node-test".to_string()),
        )
        .expect("accounting");
        let join = handle.join.lock().await.take().expect("join");
        drop(handle);
        tokio::time::timeout(Duration::from_secs(1), join)
            .await
            .expect("closed shutdown channel stops blocking task")
            .expect("flusher exits cleanly");
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn usage_flusher_keeps_sync_journal_work_off_request_runtime() {
        struct BlockingSink {
            started: tokio::sync::Notify,
            release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
            timed_out: std::sync::atomic::AtomicBool,
        }
        #[async_trait::async_trait]
        impl UsageEventSink for BlockingSink {
            async fn append_usage_events(&self, _events: &[UsageEvent]) -> anyhow::Result<()> {
                self.started.notify_one();
                let timed_out = self
                    .release
                    .lock()
                    .expect("release lock")
                    .recv_timeout(Duration::from_millis(500))
                    .is_err();
                self.timed_out
                    .store(timed_out, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
        }
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let analytics_sink = Arc::new(BlockingSink {
            started: tokio::sync::Notify::new(),
            release: std::sync::Mutex::new(release_rx),
            timed_out: std::sync::atomic::AtomicBool::new(false),
        });
        let (_journal_root, journal_sink) = test_journal_sink();
        let (_backlog_root, rollup_backlog) = test_rollup_backlog();
        let config = Arc::new(RwLock::new(AdminRuntimeConfig {
            usage_event_flush_batch_size: 1,
            ..AdminRuntimeConfig::default()
        }));
        let (sink, handle) = super::UsageAccounting::new(
            Arc::new(RecordingUsageRollupSink::default()),
            journal_sink,
            analytics_sink.clone(),
            config,
            rollup_backlog,
            super::PendingUsageRollups::default(),
            Some("node-test".to_string()),
        )
        .expect("usage accounting");
        sink.append_usage_events_owned(vec![sample_usage_event("evt-blocking")])
            .await
            .expect("enqueue");
        tokio::time::timeout(Duration::from_secs(2), analytics_sink.started.notified())
            .await
            .expect("writer started");
        // This timer represents an unrelated health or admin request on the
        // single-threaded runtime. It must run while the writer is blocked.
        tokio::time::sleep(Duration::from_millis(20)).await;
        release_tx.send(()).expect("release writer");
        handle.shutdown().await;
        assert!(!analytics_sink
            .timed_out
            .load(std::sync::atomic::Ordering::SeqCst));
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn usage_flusher_parks_rollup_after_bounded_failures() {
        let rollup_sink = Arc::new(FailingUsageRollupSink::default());
        let analytics_sink = Arc::new(RecordingUsageEventSink::default());
        let (_journal_root, journal_sink) = test_journal_sink();
        let (_backlog_root, rollup_backlog) = test_rollup_backlog();
        let runtime_config = Arc::new(RwLock::new(AdminRuntimeConfig {
            usage_event_flush_batch_size: 1,
            usage_event_flush_interval_seconds: 1,
            ..AdminRuntimeConfig::default()
        }));
        let (sink, handle) = super::UsageAccounting::new(
            rollup_sink.clone(),
            journal_sink,
            analytics_sink.clone(),
            runtime_config,
            rollup_backlog,
            super::PendingUsageRollups::default(),
            Some("node-test".to_string()),
        )
        .expect("usage accounting");

        sink.append_usage_event(&sample_usage_event("evt-rollup-fail"))
            .await
            .expect("enqueue event");

        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                if *rollup_sink.attempts.lock().await >= super::USAGE_EVENT_ROLLUP_MAX_ATTEMPTS {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("usage rollup was not parked after bounded attempts");

        tokio::time::sleep(Duration::from_millis(1_100)).await;
        assert_eq!(*rollup_sink.attempts.lock().await, super::USAGE_EVENT_ROLLUP_MAX_ATTEMPTS);
        assert_eq!(analytics_sink.batches.lock().await.as_slice(), &[vec![
            "evt-rollup-fail".to_string()
        ]]);
        assert!(sink.pending_rollups.delta_for_key("key-runtime").is_some());
        handle.shutdown().await;
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn usage_flusher_retries_parked_rollup_without_new_live_events() {
        let rollup_sink =
            Arc::new(RecoveringUsageRollupSink::new(super::USAGE_EVENT_ROLLUP_MAX_ATTEMPTS));
        let analytics_sink = Arc::new(RecordingUsageEventSink::default());
        let (_journal_root, journal_sink) = test_journal_sink();
        let (_backlog_root, rollup_backlog) = test_rollup_backlog();
        let runtime_config = Arc::new(RwLock::new(AdminRuntimeConfig {
            usage_event_flush_batch_size: 1,
            usage_event_flush_interval_seconds: 1,
            ..AdminRuntimeConfig::default()
        }));
        let (sink, handle) = super::UsageAccounting::new(
            rollup_sink.clone(),
            journal_sink,
            analytics_sink,
            runtime_config,
            rollup_backlog,
            super::PendingUsageRollups::default(),
            Some("node-test".to_string()),
        )
        .expect("usage accounting");

        sink.append_usage_event(&sample_usage_event("evt-rollup-retry-window"))
            .await
            .expect("enqueue event");

        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                if *rollup_sink.attempts.lock().await > super::USAGE_EVENT_ROLLUP_MAX_ATTEMPTS
                    && !rollup_sink.batches.lock().await.is_empty()
                    && sink.pending_rollups.delta_for_key("key-runtime").is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("parked rollup was not retried after retry window elapsed");

        handle.shutdown().await;
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn rollup_marker_prune_waits_until_backlog_is_drained() {
        let rollup_sink = RecordingUsageRollupSink::default();
        let (_backlog_root, mut rollup_backlog) = test_rollup_backlog();
        let events = vec![sample_usage_event("evt-prune-wait")];
        let rollup_batch = UsageRollupBatch::from_usage_events(
            "prune-wait-rollup".to_string(),
            Some("node-test".to_string()),
            1_700_000_000_000,
            &events,
        )
        .expect("aggregate rollup batch");
        rollup_backlog
            .append_batches(std::slice::from_ref(&rollup_batch))
            .expect("append parked rollup");
        let now = Instant::now();
        let mut last_prune_at = None;

        super::prune_usage_rollup_batch_markers_if_due(
            &rollup_sink,
            &mut last_prune_at,
            now,
            &rollup_backlog,
        )
        .await;

        assert!(rollup_sink.pruned_before_ms.lock().await.is_empty());
        assert!(last_prune_at.is_none());
        let claim = rollup_backlog
            .claim_next()
            .expect("claim backlog")
            .expect("claim");
        rollup_backlog
            .complete_claim(claim)
            .expect("complete backlog claim");

        super::prune_usage_rollup_batch_markers_if_due(
            &rollup_sink,
            &mut last_prune_at,
            now,
            &rollup_backlog,
        )
        .await;

        assert_eq!(rollup_sink.pruned_before_ms.lock().await.len(), 1);
        assert_eq!(last_prune_at, Some(now));
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn parked_rollup_backlog_quarantines_digest_mismatch() {
        let rollup_sink = DigestMismatchUsageRollupSink::default();
        let analytics_sink = RecordingUsageEventSink::default();
        let pending_rollups = super::PendingUsageRollups::default();
        let (_backlog_root, mut rollup_backlog) = test_rollup_backlog();
        let events = vec![sample_usage_event("evt-poison-rollup")];
        let rollup_batch = UsageRollupBatch::from_usage_events(
            "poison-rollup".to_string(),
            Some("node-test".to_string()),
            1_700_000_000_000,
            &events,
        )
        .expect("aggregate rollup batch");
        pending_rollups
            .add_batch(&rollup_batch)
            .expect("add pending rollup");
        rollup_backlog
            .append_batches(std::slice::from_ref(&rollup_batch))
            .expect("append parked rollup");
        let mut buffer = Vec::new();
        let mut buffered_bytes = 0usize;
        let mut flush_count = 0u64;
        let mut rollup_retry = super::UsageRollupRetryState::default();

        super::flush_usage_event_buffer(
            super::UsageEventFlushTargets {
                rollup_sink: &rollup_sink,
                analytics_sink: &analytics_sink,
                pending_rollups: &pending_rollups,
                source_node_id: Some("node-test"),
            },
            super::UsageEventFlushState {
                buffer: &mut buffer,
                buffered_bytes: &mut buffered_bytes,
                flush_count: &mut flush_count,
                rollup_retry: &mut rollup_retry,
                flush_interval: Duration::from_secs(1),
                rollup_backlog: &mut rollup_backlog,
            },
            "usage event batch flush failed",
        )
        .await;

        assert_eq!(*rollup_sink.attempts.lock().await, 1);
        assert_eq!(rollup_backlog.sealed_file_count().expect("sealed count"), 0);
        assert!(rollup_backlog
            .read_all_pending_batches()
            .expect("pending batches")
            .is_empty());
        assert!(pending_rollups.delta_for_key("key-runtime").is_none());
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn usage_flusher_keeps_accepting_events_when_rollup_retries_fail() {
        let rollup_sink = Arc::new(FailingUsageRollupSink::default());
        let analytics_sink = Arc::new(RecordingUsageEventSink::default());
        let (_journal_root, journal_sink) = test_journal_sink();
        let (_backlog_root, rollup_backlog) = test_rollup_backlog();
        let runtime_config = Arc::new(RwLock::new(AdminRuntimeConfig {
            usage_event_flush_batch_size: 1,
            usage_event_flush_interval_seconds: 1,
            ..AdminRuntimeConfig::default()
        }));
        let (sink, handle) = super::UsageAccounting::new(
            rollup_sink,
            journal_sink,
            analytics_sink.clone(),
            runtime_config,
            rollup_backlog,
            super::PendingUsageRollups::default(),
            Some("node-test".to_string()),
        )
        .expect("usage accounting");

        sink.append_usage_event(&sample_usage_event("evt-rollup-fail-1"))
            .await
            .expect("enqueue first event");
        sink.append_usage_event(&sample_usage_event("evt-rollup-fail-2"))
            .await
            .expect("enqueue second event");

        tokio::time::timeout(Duration::from_millis(1_500), async {
            loop {
                if analytics_sink.batches.lock().await.len() >= 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("rollup retry backlog blocked new usage events from analytics");

        let batches = analytics_sink.batches.lock().await;
        assert_eq!(batches.as_slice(), &[vec!["evt-rollup-fail-1".to_string()], vec![
            "evt-rollup-fail-2".to_string()
        ]]);
        assert!(sink.pending_rollups.delta_for_key("key-runtime").is_some());
        handle.shutdown().await;
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn parked_rollup_backlog_recovers_after_live_rollup_succeeds() {
        let rollup_sink = RecoveringUsageRollupSink::new(1);
        let analytics_sink = RecordingUsageEventSink::default();
        let pending_rollups = super::PendingUsageRollups::default();
        let (_backlog_root, mut rollup_backlog) = test_rollup_backlog();
        let mut buffer = vec![sample_usage_event("evt-parked")];
        pending_rollups
            .add_events(&buffer)
            .expect("add first pending rollup");
        let mut buffered_bytes = buffer
            .iter()
            .map(super::estimate_usage_event_bytes)
            .sum::<usize>();
        let mut flush_count = 0u64;
        let mut rollup_retry = super::UsageRollupRetryState::default();

        super::flush_usage_event_buffer(
            super::UsageEventFlushTargets {
                rollup_sink: &rollup_sink,
                analytics_sink: &analytics_sink,
                pending_rollups: &pending_rollups,
                source_node_id: Some("node-test"),
            },
            super::UsageEventFlushState {
                buffer: &mut buffer,
                buffered_bytes: &mut buffered_bytes,
                flush_count: &mut flush_count,
                rollup_retry: &mut rollup_retry,
                flush_interval: Duration::from_secs(1),
                rollup_backlog: &mut rollup_backlog,
            },
            "usage event batch flush failed",
        )
        .await;

        assert!(!rollup_retry.retry_suspended(Instant::now()));
        assert_eq!(rollup_backlog.sealed_file_count().expect("sealed count"), 1);
        assert!(pending_rollups.delta_for_key("key-runtime").is_some());
        assert_eq!(analytics_sink.batches.lock().await.as_slice(), &[vec![
            "evt-parked".to_string()
        ]]);

        buffer = vec![sample_usage_event("evt-live-recovery")];
        buffered_bytes = buffer
            .iter()
            .map(super::estimate_usage_event_bytes)
            .sum::<usize>();
        pending_rollups
            .add_events(&buffer)
            .expect("add recovery pending rollup");
        super::flush_usage_event_buffer(
            super::UsageEventFlushTargets {
                rollup_sink: &rollup_sink,
                analytics_sink: &analytics_sink,
                pending_rollups: &pending_rollups,
                source_node_id: Some("node-test"),
            },
            super::UsageEventFlushState {
                buffer: &mut buffer,
                buffered_bytes: &mut buffered_bytes,
                flush_count: &mut flush_count,
                rollup_retry: &mut rollup_retry,
                flush_interval: Duration::from_secs(1),
                rollup_backlog: &mut rollup_backlog,
            },
            "usage event batch flush failed",
        )
        .await;

        // Local persistence is independent of remote replay. First replay fails,
        // then the same compact batch and the next batch succeed.
        for _ in 0..3 {
            super::flush_usage_event_buffer(
                super::UsageEventFlushTargets {
                    rollup_sink: &rollup_sink,
                    analytics_sink: &analytics_sink,
                    pending_rollups: &pending_rollups,
                    source_node_id: Some("node-test"),
                },
                super::UsageEventFlushState {
                    buffer: &mut buffer,
                    buffered_bytes: &mut buffered_bytes,
                    flush_count: &mut flush_count,
                    rollup_retry: &mut rollup_retry,
                    flush_interval: Duration::from_secs(1),
                    rollup_backlog: &mut rollup_backlog,
                },
                "replay test",
            )
            .await;
        }
        assert!(!rollup_retry.retry_suspended(Instant::now()));
        assert_eq!(rollup_backlog.sealed_file_count().expect("sealed count"), 0);
        assert!(pending_rollups.delta_for_key("key-runtime").is_none());
        assert_eq!(rollup_sink.batches.lock().await.len(), 2);
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn usage_accounting_buffers_rollups_and_overlays_auth_until_flush() {
        let rollup_sink = Arc::new(RecordingUsageRollupSink::default());
        let analytics_sink = Arc::new(RecordingUsageEventSink::default());
        let (_journal_root, journal_sink) = test_journal_sink();
        let (_backlog_root, rollup_backlog) = test_rollup_backlog();
        let runtime_config = Arc::new(RwLock::new(AdminRuntimeConfig {
            usage_event_flush_batch_size: 2,
            usage_event_flush_interval_seconds: 3600,
            ..AdminRuntimeConfig::default()
        }));
        let (accounting, _handle) = super::UsageAccounting::new(
            rollup_sink.clone(),
            journal_sink,
            analytics_sink.clone(),
            runtime_config,
            rollup_backlog,
            super::PendingUsageRollups::default(),
            Some("node-test".to_string()),
        )
        .expect("usage accounting");
        let control_store = super::UsageAccountingControlStore::new(
            Arc::new(StaticControlStore {
                key: sample_authenticated_key(),
                anthropic_channel_usage: Arc::new(Mutex::new(Vec::new())),
            }),
            accounting.clone(),
        );

        accounting
            .append_usage_event(&sample_usage_event("evt-1"))
            .await
            .expect("enqueue first event");
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert!(rollup_sink.batches.lock().await.is_empty());
        assert!(analytics_sink.batches.lock().await.is_empty());
        let key = control_store
            .authenticate_bearer_secret("secret")
            .await
            .expect("authenticate")
            .expect("key exists");
        assert_eq!(key.billable_tokens_used, 17);

        accounting
            .append_usage_event(&sample_usage_event("evt-2"))
            .await
            .expect("enqueue second event");
        wait_for_recorded_rollup_batches(&rollup_sink, 1).await;
        wait_for_recorded_batches(&analytics_sink, 1).await;

        assert_eq!(rollup_sink.batches.lock().await.len(), 1);
        assert_eq!(analytics_sink.batches.lock().await.as_slice(), &[vec![
            "evt-1".to_string(),
            "evt-2".to_string()
        ]]);
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn usage_accounting_control_store_forwards_anthropic_channel_usage() {
        let rollup_sink = Arc::new(RecordingUsageRollupSink::default());
        let analytics_sink = Arc::new(RecordingUsageEventSink::default());
        let (_journal_root, journal_sink) = test_journal_sink();
        let (_backlog_root, rollup_backlog) = test_rollup_backlog();
        let runtime_config = Arc::new(RwLock::new(AdminRuntimeConfig::default()));
        let (accounting, _handle) = super::UsageAccounting::new(
            rollup_sink,
            journal_sink,
            analytics_sink,
            runtime_config,
            rollup_backlog,
            super::PendingUsageRollups::default(),
            Some("node-test".to_string()),
        )
        .expect("usage accounting");
        let recorded_usage = Arc::new(Mutex::new(Vec::new()));
        let control_store = super::UsageAccountingControlStore::new(
            Arc::new(StaticControlStore {
                key: sample_authenticated_key(),
                anthropic_channel_usage: recorded_usage.clone(),
            }),
            accounting,
        );
        let delta = AnthropicUpstreamChannelUsageDelta {
            input_uncached_tokens: 11,
            input_cached_tokens: 3,
            output_tokens: 5,
            billable_tokens: 36,
            usage_missing: false,
            used_at_ms: 1_700_000_000_123,
        };

        control_store
            .record_anthropic_upstream_channel_usage("yl", delta)
            .await
            .expect("forward channel usage");

        assert_eq!(recorded_usage.lock().await.as_slice(), &[("yl".to_string(), delta)]);
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn usage_accounting_loads_initial_rollup_backlog_into_overlay() {
        let rollup_sink = Arc::new(RecordingUsageRollupSink::default());
        let analytics_sink = Arc::new(RecordingUsageEventSink::default());
        let (_journal_root, journal_sink) = test_journal_sink();
        let (_backlog_root, rollup_backlog) = test_rollup_backlog();
        let runtime_config = Arc::new(RwLock::new(AdminRuntimeConfig::default()));
        let initial_batch = UsageRollupBatch {
            batch_id: "startup-backlog-1".to_string(),
            source_node_id: Some("node-test".to_string()),
            created_at_ms: 1_700_000_000_000,
            source_event_count: 1,
            deltas: vec![KeyUsageRollupDelta {
                key_id: "key-runtime".to_string(),
                input_uncached_tokens: 10,
                input_cached_tokens: 0,
                output_tokens: 2,
                billable_tokens: 12,
                credit_total: 0.0,
                credit_missing_events: 0,
                last_used_at_ms: Some(1_700_000_000_000),
            }],
            last_used_at_ms_counts: Vec::new(),
            account_model_deltas: Vec::new(),
        };
        let initial_pending_rollups = super::PendingUsageRollups::default();
        initial_pending_rollups
            .add_batch(&initial_batch)
            .expect("add initial pending batch");
        let (accounting, _handle) = super::UsageAccounting::new(
            rollup_sink,
            journal_sink,
            analytics_sink,
            runtime_config,
            rollup_backlog,
            initial_pending_rollups,
            Some("node-test".to_string()),
        )
        .expect("usage accounting");
        let control_store = super::UsageAccountingControlStore::new(
            Arc::new(StaticControlStore {
                key: sample_authenticated_key(),
                anthropic_channel_usage: Arc::new(Mutex::new(Vec::new())),
            }),
            accounting,
        );

        let key = control_store
            .authenticate_bearer_secret("secret")
            .await
            .expect("authenticate")
            .expect("key exists");

        assert_eq!(key.billable_tokens_used, 17);
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn batched_usage_sink_flushes_when_batch_size_reached() {
        let rollup_sink = Arc::new(RecordingUsageRollupSink::default());
        let analytics_sink = Arc::new(RecordingUsageEventSink::default());
        let (_journal_root, journal_sink) = test_journal_sink();
        let (_backlog_root, rollup_backlog) = test_rollup_backlog();
        let runtime_config = Arc::new(RwLock::new(AdminRuntimeConfig {
            usage_event_flush_batch_size: 2,
            usage_event_flush_interval_seconds: 3600,
            ..AdminRuntimeConfig::default()
        }));
        let (sink, _handle) = super::UsageAccounting::new(
            rollup_sink.clone(),
            journal_sink,
            analytics_sink.clone(),
            runtime_config,
            rollup_backlog,
            super::PendingUsageRollups::default(),
            Some("node-test".to_string()),
        )
        .expect("usage accounting");

        sink.append_usage_event(&sample_usage_event("evt-1"))
            .await
            .expect("enqueue first event");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rollup_sink.batches.lock().await.is_empty());
        assert!(analytics_sink.batches.lock().await.is_empty());

        sink.append_usage_event(&sample_usage_event("evt-2"))
            .await
            .expect("enqueue second event");
        wait_for_recorded_rollup_batches(&rollup_sink, 1).await;
        wait_for_recorded_batches(&analytics_sink, 1).await;

        let batches = analytics_sink.batches.lock().await;
        assert_eq!(batches.as_slice(), &[vec!["evt-1".to_string(), "evt-2".to_string()]]);
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn batched_usage_sink_flushes_remaining_events_when_sender_closes() {
        let rollup_sink = Arc::new(RecordingUsageRollupSink::default());
        let analytics_sink = Arc::new(RecordingUsageEventSink::default());
        let (_journal_root, journal_sink) = test_journal_sink();
        let (_backlog_root, rollup_backlog) = test_rollup_backlog();
        let runtime_config = Arc::new(RwLock::new(AdminRuntimeConfig {
            usage_event_flush_batch_size: 256,
            usage_event_flush_interval_seconds: 3600,
            ..AdminRuntimeConfig::default()
        }));
        let (sink, _handle) = super::UsageAccounting::new(
            rollup_sink,
            journal_sink,
            analytics_sink.clone(),
            runtime_config,
            rollup_backlog,
            super::PendingUsageRollups::default(),
            Some("node-test".to_string()),
        )
        .expect("usage accounting");

        sink.append_usage_event(&sample_usage_event("evt-1"))
            .await
            .expect("enqueue event");
        drop(sink);
        wait_for_recorded_batches(&analytics_sink, 1).await;

        let batches = analytics_sink.batches.lock().await;
        assert_eq!(batches.as_slice(), &[vec!["evt-1".to_string()]]);
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn batched_usage_sink_flushes_remaining_events_on_shutdown_signal() {
        let rollup_sink = Arc::new(RecordingUsageRollupSink::default());
        let analytics_sink = Arc::new(RecordingUsageEventSink::default());
        let (_journal_root, journal_sink) = test_journal_sink();
        let (_backlog_root, rollup_backlog) = test_rollup_backlog();
        let runtime_config = Arc::new(RwLock::new(AdminRuntimeConfig {
            usage_event_flush_batch_size: 256,
            usage_event_flush_interval_seconds: 3600,
            ..AdminRuntimeConfig::default()
        }));
        let (sink, handle) = super::UsageAccounting::new(
            rollup_sink,
            journal_sink,
            analytics_sink.clone(),
            runtime_config,
            rollup_backlog,
            super::PendingUsageRollups::default(),
            Some("node-test".to_string()),
        )
        .expect("usage accounting");

        sink.append_usage_event(&sample_usage_event("evt-1"))
            .await
            .expect("enqueue event");
        handle.shutdown().await;

        let batches = analytics_sink.batches.lock().await;
        assert_eq!(batches.as_slice(), &[vec!["evt-1".to_string()]]);
    }
    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn usage_batch_flush_triggers_are_independent() {
        for trigger in ["count", "time", "bytes"] {
            let analytics = Arc::new(RecordingUsageEventSink::default());
            let (_journal_root, journal) = test_journal_sink();
            let (_backlog_root, backlog) = test_rollup_backlog();
            let event = sample_usage_event("evt-threshold");
            let config = AdminRuntimeConfig {
                usage_event_flush_batch_size: if trigger == "count" { 2 } else { 1000 },
                usage_event_flush_interval_seconds: if trigger == "time" { 1 } else { 3600 },
                usage_event_flush_max_buffer_bytes: if trigger == "bytes" {
                    (2 * super::estimate_usage_event_bytes(&event)) as u64
                } else {
                    8 * 1024 * 1024
                },
                ..AdminRuntimeConfig::default()
            };
            let (sink, handle) = super::UsageAccounting::new(
                Arc::new(RecordingUsageRollupSink::default()),
                journal,
                analytics.clone(),
                Arc::new(RwLock::new(config)),
                backlog,
                super::PendingUsageRollups::default(),
                None,
            )
            .expect("accounting");
            sink.append_usage_events_owned(vec![event.clone()])
                .await
                .expect("first");
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(analytics.batches.lock().await.is_empty(), "{trigger}: premature flush");
            if trigger != "time" {
                sink.append_usage_events_owned(vec![event])
                    .await
                    .expect("second");
            }
            wait_for_recorded_batches(&analytics, 1).await;
            assert_eq!(
                analytics.batches.lock().await[0].len(),
                if trigger == "time" { 1 } else { 2 }
            );
            handle.shutdown().await;
        }
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn usage_byte_budget_includes_in_progress_disk_write_and_queued_records() {
        struct SlowDisk {
            started: tokio::sync::Notify,
            release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
            writes: std::sync::atomic::AtomicUsize,
        }
        #[async_trait::async_trait]
        impl UsageEventSink for SlowDisk {
            async fn append_usage_events(&self, _events: &[UsageEvent]) -> anyhow::Result<()> {
                if self
                    .writes
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                    == 0
                {
                    self.started.notify_one();
                    self.release
                        .lock()
                        .expect("release")
                        .recv_timeout(Duration::from_secs(2))?;
                }
                Ok(())
            }
        }
        let (release, rx) = std::sync::mpsc::channel();
        let disk = Arc::new(SlowDisk {
            started: tokio::sync::Notify::new(),
            release: std::sync::Mutex::new(rx),
            writes: Default::default(),
        });
        let (_journal_root, journal) = test_journal_sink();
        let (_backlog_root, backlog) = test_rollup_backlog();
        let mut event = sample_usage_event("evt-slow");
        event.response_body = Some("x".repeat(256 * 1024));
        let bytes = super::estimate_usage_event_bytes(&event);
        let (sink, handle) = super::UsageAccounting::new(
            Arc::new(RecordingUsageRollupSink::default()),
            journal,
            disk.clone(),
            Arc::new(RwLock::new(AdminRuntimeConfig {
                usage_event_flush_batch_size: 1,
                usage_event_flush_interval_seconds: 3600,
                usage_event_flush_max_buffer_bytes: (bytes * 2) as u64,
                ..AdminRuntimeConfig::default()
            })),
            backlog,
            super::PendingUsageRollups::default(),
            None,
        )
        .expect("accounting");
        sink.append_usage_events_owned(vec![event.clone()])
            .await
            .expect("first");
        tokio::time::timeout(Duration::from_secs(1), disk.started.notified())
            .await
            .expect("writing");
        sink.append_usage_events_owned(vec![event.clone()])
            .await
            .expect("second");
        assert_eq!(sink.budget.used(), bytes * 2);
        assert!(tokio::time::timeout(
            Duration::from_millis(50),
            sink.append_usage_events_owned(vec![event])
        )
        .await
        .is_err());
        assert_eq!(sink.budget.used(), bytes * 2, "cancelled admission must not leak permits");
        release.send(()).expect("unblock disk");
        handle.shutdown().await;
        assert_eq!(sink.budget.used(), 0);
        assert_eq!(disk.writes.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn usage_local_batches_continue_while_remote_rollup_is_blocked() {
        struct SlowRemote {
            started: tokio::sync::Notify,
            release: tokio::sync::Notify,
            first: std::sync::atomic::AtomicBool,
        }
        #[async_trait::async_trait]
        impl UsageRollupBatchSink for SlowRemote {
            async fn apply_usage_rollup_batches(
                &self,
                _batches: &[UsageRollupBatch],
            ) -> anyhow::Result<llm_access_core::store::UsageRollupApplyReport> {
                if !self.first.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    self.started.notify_one();
                    self.release.notified().await;
                }
                Ok(Default::default())
            }
        }
        let remote = Arc::new(SlowRemote {
            started: Default::default(),
            release: Default::default(),
            first: Default::default(),
        });
        let disk = Arc::new(RecordingUsageEventSink::default());
        let (_journal_root, journal) = test_journal_sink();
        let (_backlog_root, backlog) = test_rollup_backlog();
        let event = sample_usage_event("evt-remote");
        let (sink, handle) = super::UsageAccounting::new(
            remote.clone(),
            journal,
            disk.clone(),
            Arc::new(RwLock::new(AdminRuntimeConfig {
                usage_event_flush_batch_size: 1,
                usage_event_flush_interval_seconds: 3600,
                usage_event_flush_max_buffer_bytes: super::estimate_usage_event_bytes(&event)
                    as u64,
                ..AdminRuntimeConfig::default()
            })),
            backlog,
            super::PendingUsageRollups::default(),
            None,
        )
        .expect("accounting");
        sink.append_usage_events_owned(vec![event.clone()])
            .await
            .expect("first");
        tokio::time::timeout(Duration::from_secs(1), remote.started.notified())
            .await
            .expect("remote started");
        sink.append_usage_events_owned(vec![event])
            .await
            .expect("second");
        wait_for_recorded_batches(&disk, 2).await;
        remote.release.notify_one();
        handle.shutdown().await;
        assert_eq!(
            disk.batches.lock().await.len(),
            2,
            "remote retries never rewrite full payloads"
        );
    }
    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn byte_pressure_flushes_before_the_next_record_can_fit() {
        let disk = Arc::new(RecordingUsageEventSink::default());
        let (_journal_root, journal) = test_journal_sink();
        let (_backlog_root, backlog) = test_rollup_backlog();
        let mut event = sample_usage_event("evt-pressure");
        event.response_body = Some("x".repeat(8192));
        let limit = super::estimate_usage_event_bytes(&event) * 3 / 2;
        let (sink, handle) = super::UsageAccounting::new(
            Arc::new(RecordingUsageRollupSink::default()),
            journal,
            disk.clone(),
            Arc::new(RwLock::new(AdminRuntimeConfig {
                usage_event_flush_batch_size: 1000,
                usage_event_flush_interval_seconds: 3600,
                usage_event_flush_max_buffer_bytes: limit as u64,
                ..AdminRuntimeConfig::default()
            })),
            backlog,
            super::PendingUsageRollups::default(),
            None,
        )
        .expect("accounting");
        // Even one caller-supplied Vec must be split to fit the budget. The
        // second event triggers early flush of the first, below the threshold.
        tokio::time::timeout(
            Duration::from_secs(2),
            sink.append_usage_events_owned(vec![event.clone(), event]),
        )
        .await
        .expect("byte pressure must wake the writer")
        .expect("enqueue");
        wait_for_recorded_batches(&disk, 1).await;
        assert!(sink.budget.used() <= limit);
        handle.shutdown().await;
        let batches = disk.batches.lock().await;
        assert_eq!(batches.len(), 2);
        assert!(batches.iter().all(|batch| batch.len() == 1));
    }
    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn producer_wait_forces_flush_before_normal_timer_and_reuses_released_capacity() {
        let analytics = Arc::new(RecordingUsageEventSink::default());
        let (_jr, journal) = test_journal_sink();
        let (_br, backlog) = test_rollup_backlog();
        let (sink, handle) = super::UsageAccounting::new(
            Arc::new(RecordingUsageRollupSink::default()),
            journal,
            analytics.clone(),
            Arc::new(RwLock::new(AdminRuntimeConfig {
                usage_event_flush_batch_size: 256,
                usage_event_flush_interval_seconds: 3600,
                ..Default::default()
            })),
            backlog,
            super::PendingUsageRollups::default(),
            None,
        )
        .expect("usage accounting");
        const MIN_RESERVATION: usize = 256 * 1024;
        sink.admission.set_test_limits(3 * MIN_RESERVATION, 32);
        let completed = sink.reserve_request(0).expect("completed lease");
        let active = sink.reserve_request(0).expect("active lease");
        sink.enqueue_reserved(vec![sample_usage_event("flush-for-waiter")], Some(completed))
            .await
            .expect("enqueue");
        // Neither producer pressure nor the normal flush thresholds are full.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(analytics.batches.lock().await.is_empty());
        let admitted = tokio::time::timeout(
            Duration::from_secs(2),
            sink.reserve_request_wait(2 * MIN_RESERVATION / 3),
        )
        .await
        .expect("flush did not wake admission")
        .expect("admitted");
        assert_eq!(analytics.batches.lock().await.as_slice(), &[vec![
            "flush-for-waiter".to_string()
        ]]);
        drop(admitted);
        drop(active);
        handle.shutdown().await;
        assert_eq!(sink.budget.used(), 0);
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reserved_completions_keep_health_responsive_and_bound_pending_producers() {
        struct SlowDisk {
            started: tokio::sync::Notify,
            gate: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
            calls: std::sync::atomic::AtomicUsize,
        }
        #[async_trait::async_trait]
        impl UsageEventSink for SlowDisk {
            async fn append_usage_events(&self, _: &[UsageEvent]) -> anyhow::Result<()> {
                if self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    self.started.notify_one();
                    self.gate
                        .lock()
                        .expect("usage regression fixture")
                        .recv_timeout(Duration::from_secs(3))?;
                }
                Ok(())
            }
        }
        let (release, rx) = std::sync::mpsc::channel();
        let disk = Arc::new(SlowDisk {
            started: Default::default(),
            gate: std::sync::Mutex::new(rx),
            calls: Default::default(),
        });
        let (_jr, journal) = test_journal_sink();
        let (_br, backlog) = test_rollup_backlog();
        let (sink, handle) = super::UsageAccounting::new(
            Arc::new(RecordingUsageRollupSink::default()),
            journal,
            disk.clone(),
            Arc::new(RwLock::new(AdminRuntimeConfig {
                usage_event_flush_batch_size: 1,
                usage_event_flush_max_buffer_bytes: 3 * 256 * 1024,
                ..Default::default()
            })),
            backlog,
            super::PendingUsageRollups::default(),
            None,
        )
        .expect("usage regression fixture");
        sink.admission.set_test_limits(3 * 256 * 1024, 3);
        let leases: Vec<_> = (0..3)
            .map(|_| sink.reserve_request(0).expect("usage regression fixture"))
            .collect();
        let mut leases = leases.into_iter();
        let mut first = sample_usage_event("reserved-first");
        first.response_body = Some("x".repeat(1024 * 1024));
        sink.enqueue_reserved(vec![first], leases.next())
            .await
            .expect("usage regression fixture");
        disk.started.notified().await;
        let mut tasks = Vec::new();
        for (i, lease) in leases.enumerate() {
            let sink = sink.clone();
            let mut event = sample_usage_event(&format!("reserved-pending-{i}"));
            event.response_body = Some("x".repeat(1024 * 1024));
            tasks.push(tokio::spawn(async move {
                sink.enqueue_reserved(vec![event], Some(lease)).await
            }));
        }
        let start = Instant::now();
        let ping = tokio::spawn(async { 200 });
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(200), ping)
                .await
                .expect("usage regression fixture")
                .expect("usage regression fixture"),
            200
        );
        assert!(start.elapsed() < Duration::from_secs(1));
        for _ in 0..32 {
            assert!(sink.reserve_request(0).is_err(), "reject before allocating another body");
        }
        let shutdown = tokio::spawn(async move { handle.shutdown().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!shutdown.is_finished(), "shutdown must retain pending completions");
        release.send(()).expect("usage regression fixture");
        for task in tasks {
            task.await
                .expect("usage regression fixture")
                .expect("usage regression fixture");
        }
        tokio::time::timeout(Duration::from_secs(3), shutdown)
            .await
            .expect("usage regression fixture")
            .expect("usage regression fixture");
        assert_eq!(sink.budget.used(), 0);
    }

    #[cfg(any(feature = "duckdb-runtime", feature = "duckdb-bundled"))]
    #[tokio::test]
    async fn crash_after_usage_commit_keeps_recoverable_quota_in_the_same_block() {
        if let Ok(root) = std::env::var("LLM_USAGE_TEST_CRASH_ROOT") {
            struct CrashSink(Arc<crate::usage_journal::JournalUsageEventSink>);
            #[async_trait::async_trait]
            impl UsageEventSink for CrashSink {
                async fn append_usage_events(&self, _: &[UsageEvent]) -> anyhow::Result<()> {
                    panic!("accounted entrypoint required")
                }
                async fn append_accounted_usage_events(
                    &self,
                    events: &[UsageEvent],
                    rollup: &UsageRollupBatch,
                ) -> anyhow::Result<()> {
                    self.0.append_accounted_usage_events(events, rollup).await?;
                    std::process::exit(0);
                }
            }
            let root = std::path::PathBuf::from(root);
            let journal = Arc::new(
                crate::usage_journal::JournalUsageEventSink::open(
                    root.join("journal"),
                    &AdminRuntimeConfig {
                        usage_journal_fsync_interval_ms: 0,
                        ..Default::default()
                    },
                )
                .expect("usage regression fixture"),
            );
            let mut backlog =
                crate::rollup_backlog::UsageRollupBacklog::open_for_tests(root.join("backlog"))
                    .expect("usage regression fixture");
            let mut buffer = vec![sample_usage_event("crash-window")];
            let mut bytes = super::estimate_usage_event_bytes(&buffer[0]);
            let mut count = 0;
            super::flush_usage_event_buffer(
                super::UsageEventFlushTargets {
                    rollup_sink: &RecordingUsageRollupSink::default(),
                    analytics_sink: &CrashSink(journal),
                    pending_rollups: &super::PendingUsageRollups::default(),
                    source_node_id: None,
                },
                super::UsageEventFlushState {
                    buffer: &mut buffer,
                    buffered_bytes: &mut bytes,
                    flush_count: &mut count,
                    rollup_retry: &mut Default::default(),
                    flush_interval: Duration::from_secs(15),
                    rollup_backlog: &mut backlog,
                },
                "crash test",
            )
            .await;
            panic!("exit injection not reached");
        }
        let root = tempfile::tempdir().expect("usage regression fixture");
        let child = std::process::Command::new(
            std::env::current_exe().expect("usage regression fixture"),
        )
        .args([
            "--exact",
            "runtime::tests::crash_after_usage_commit_keeps_recoverable_quota_in_the_same_block",
            "--nocapture",
        ])
        .env("LLM_USAGE_TEST_CRASH_ROOT", root.path())
        .output()
        .expect("usage regression fixture");
        assert!(child.status.success(), "{}", String::from_utf8_lossy(&child.stderr));
        let _reopened = crate::usage_journal::JournalUsageEventSink::open(
            root.path().join("journal"),
            &AdminRuntimeConfig::default(),
        )
        .expect("usage regression fixture");
        let mut events = Vec::new();
        let mut rollups = Vec::new();
        for path in
            std::fs::read_dir(root.path().join("journal/sealed")).expect("usage regression fixture")
        {
            for batch in llm_usage_journal::JournalReader::open(
                &path.expect("usage regression fixture").path(),
            )
            .expect("usage regression fixture")
            .read_all_batches()
            .expect("usage regression fixture")
            {
                events.extend(
                    batch
                        .events
                        .into_iter()
                        .map(|event| event.into_usage_event()),
                );
                rollups.extend(batch.rollup);
            }
        }
        assert_eq!(events.len(), 1);
        assert_eq!(rollups.len(), 1);
        assert_eq!(rollups[0].source_event_count, 1);
        assert_eq!(rollups[0].deltas[0].billable_tokens, events[0].billable_tokens);
        let backlog =
            crate::rollup_backlog::UsageRollupBacklog::open_for_tests(root.path().join("backlog"))
                .expect("usage regression fixture");
        assert!(
            backlog
                .read_all_pending_batches()
                .expect("usage regression fixture")
                .is_empty(),
            "exit occurred before the separate backlog write"
        );
    }
}
