//! Shared bootstrap without provider registries or maintenance tasks.
use std::{sync::Arc, time::Duration};

use anyhow::Context;
use llm_access_core::{
    rpm_limiter::RpmLimiter,
    store::{
        AdminAccountGroupStore, AdminAccountUsageStore, AdminConfigStore, AdminKeyStore,
        AdminModerationStore, ManagedAccountStore, ProviderRouteStore, UsageRollupBatchSink,
    },
};
use llm_access_managed_protocol::monitor::MonitorHandle;
use llm_access_store::postgres::PostgresControlRepository;
use sha2::{Digest, Sha256};

use super::{
    config::ServeConfig,
    dispatch_snapshot::{ManagedDispatchCache, ManagedDispatchSource, MIN_REFRESH_INTERVAL},
    journal_bridge, AppState,
};
use crate::{
    moderation::ModerationGate, provider::RequestLimiter, rollup_backlog::UsageRollupBacklog,
    usage_journal::JournalUsageEventSink,
};
/// Initialize provider-neutral state; the binary owns its provider tasks and
/// router.
pub async fn initialize(
    config: &ServeConfig,
    scope: crate::AccountScope,
    process_name: &str,
) -> anyhow::Result<(AppState, Arc<PostgresControlRepository>, Duration)> {
    let allowed_upstreams = scope.allowed_upstreams();
    std::fs::create_dir_all(&config.state_root)
        .with_context(|| format!("create managed state root `{}`", config.state_root.display()))?;
    let journal_dir = config.journal_dir();
    std::fs::create_dir_all(&journal_dir)
        .with_context(|| format!("create shared usage journal `{}`", journal_dir.display()))?;

    let database_url =
        std::env::var(&config.postgres_control_database_url_env).with_context(|| {
            format!("missing control database env `{}`", config.postgres_control_database_url_env)
        })?;
    let request_cache = match std::env::var(&config.request_cache_url_env) {
        Ok(url) => Some(llm_access_store::request_cache::RequestCacheConfig {
            url,
            key_prefix: config.request_cache_key_prefix.clone(),
        }),
        Err(std::env::VarError::NotPresent) => None,
        Err(error) => return Err(error.into()),
    };
    let repository = Arc::new(
        PostgresControlRepository::connect_without_migrations(&database_url, request_cache.clone())
            .await
            .context("connect shared Postgres control repository")?
            .with_managed_account_scope(scope),
    );
    repository
        .verify_managed_account_schema()
        .await
        .context("verify shared managed account schema")?;
    let runtime_config = repository
        .get_admin_runtime_config()
        .await
        .context("load shared runtime configuration")?;
    let moderation_fallback_key_digest =
        (!runtime_config.moderation_fallback_api_key.trim().is_empty()).then(|| {
            Sha256::digest(runtime_config.moderation_fallback_api_key.trim().as_bytes()).into()
        });

    let moderation_store: Arc<dyn AdminModerationStore> = repository.clone();
    let moderation = ModerationGate::new(moderation_store);
    moderation
        .reload()
        .await
        .context("load shared moderation snapshot")?;
    tokio::spawn(Arc::clone(&moderation).run_refresh_loop());

    let usage_journal = Arc::new(
        JournalUsageEventSink::open(journal_dir, &runtime_config)
            .context("open shared usage journal")?,
    );
    // The raw-event journal is intentionally shared with the main API, but
    // each process needs its own rollup writer/claim namespace so concurrent
    // sequence allocation and replay cannot race.
    let rollup_backlog =
        UsageRollupBacklog::open(config.journal_dir().join(process_name), &runtime_config)
            .context("open managed usage rollup backlog")?;
    tokio::spawn({
        let journal = Arc::clone(&usage_journal);
        async move {
            loop {
                tokio::time::sleep(Duration::from_secs(30)).await;
                journal.maintain();
            }
        }
    });

    let (monitor, completions) = MonitorHandle::with_completion_channel();

    let dispatch = ManagedDispatchCache::initialize(ManagedDispatchSource::new_for_upstreams(
        repository.clone() as Arc<dyn AdminKeyStore>,
        repository.clone() as Arc<dyn ProviderRouteStore>,
        repository.clone() as Arc<dyn ManagedAccountStore>,
        allowed_upstreams,
    ))
    .await
    .context("load initial local managed dispatch snapshot")?;
    tokio::spawn(journal_bridge::pump_completed_requests(
        completions,
        Arc::clone(&usage_journal),
        repository.clone() as Arc<dyn UsageRollupBatchSink>,
        Arc::clone(&dispatch),
        rollup_backlog,
    ));
    let refresh_interval =
        Duration::from_secs(config.refresh_interval_seconds).max(MIN_REFRESH_INTERVAL);


    let admin = crate::ManagedAccountAdminState::new(
        repository.clone() as Arc<dyn AdminConfigStore>,
        repository.clone() as Arc<dyn AdminKeyStore>,
        repository.clone() as Arc<dyn AdminAccountGroupStore>,
        repository.clone() as Arc<dyn AdminAccountUsageStore>,
        repository.clone() as Arc<dyn ManagedAccountStore>,
    )
    .with_scope(scope);
    let credential_refresher = admin.credential_refresher();
    let global_request_limiter = crate::global_request_limiter::GlobalRequestLimiter::connect(
        request_cache,
        repository.clone(),
    )
    .await?;
    let state = AppState {
        global_request_limiter,
        admin,
        dispatch,
        credential_refresher,
        request_limiter: Arc::new(RequestLimiter::default()),
        rpm_limiter: Arc::new(RpmLimiter::default()),
        moderation,
        moderation_fallback_key_digest,
        monitor,
    };

    Ok((state, repository, refresh_interval))
}
