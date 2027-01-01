//! Cursor/Grok service bootstrap.
use std::sync::Arc;

use anyhow::Context;
use llm_access::managed_data_plane::{
    dispatch_snapshot::ManagedDispatchCache,
    grok::{self, RefreshSchedule},
};
use llm_access_core::store::ManagedAccountStore;
use llm_access_cursor_protocol::registry::Registry;

use crate::config::ServeConfig;
/// Start the Cursor/Grok data plane and its own maintenance tasks.
pub async fn serve(config: ServeConfig) -> anyhow::Result<()> {
    let (mut state, repository, interval) = llm_access::managed_data_plane::service::initialize(
        &config,
        llm_access::AccountScope::Cursor,
        "cursor",
    )
    .await?;
    state.admin = state.admin.with_grok_reset_store(repository.clone());
    let resets = state
        .admin
        .grok_reset_service()
        .context("Cursor reset service is not configured")?;
    let accounts = repository.clone() as Arc<dyn ManagedAccountStore>;
    let schedule = RefreshSchedule::new(interval);
    tokio::spawn(run_grok_auto_reset_loop(
        accounts.clone(),
        resets.clone(),
        schedule.clone(),
        state.dispatch.clone(),
    ));
    tokio::spawn(run_account_snapshot_refresh_loop(
        resets,
        accounts,
        state.credential_refresher.clone(),
        state.dispatch.clone(),
        schedule.clone(),
        llm_access::AccountScope::Cursor.allowed_upstreams(),
    ));
    let admin = llm_access::cursor_admin_router(state.admin.clone())
        .merge(grok::router(&state, repository.clone(), schedule))
        .merge(llm_access::oauth::router(repository));
    let usage = state.usage.clone();
    let router =
        llm_access::managed_data_plane::http::router(state, admin, Arc::new(Registry::new()));
    llm_access::allocator::collect_process_allocator();
    let listener = tokio::net::TcpListener::bind(config.bind)
        .await
        .context("bind Cursor gateway")?;
    let result =
        axum::serve(listener, router.into_make_service_with_connect_info::<std::net::SocketAddr>())
            .with_graceful_shutdown(llm_access::shutdown_signal())
            .await
            .context("serve Cursor gateway");
    usage.shutdown().await;
    result
}
async fn run_grok_auto_reset_loop(
    accounts: Arc<dyn ManagedAccountStore>,
    resets: Arc<llm_access::grok_reset_credit::GrokResetService>,
    schedule: RefreshSchedule,
    dispatch: Arc<ManagedDispatchCache>,
) {
    let _running = schedule.policy_lifetime();
    // The general catalog/snapshot loop runs every 30 minutes. Low-allowance
    // reset policies need a separate cadence without polling other providers.
    loop {
        if !llm_access_cursor_protocol::grok_reset::grok_reset_status()
            .await
            .is_available()
        {
            // Process configuration is immutable; a failed solver is never
            // probed again by this timer. Normal account maintenance continues.
            return;
        }
        let accounts = match accounts.list_managed_accounts().await {
            Ok(accounts) => accounts,
            Err(error) => {
                tracing::warn!(%error, "failed to load Grok automatic reset policies");
                schedule.wait_policy().await;
                continue;
            },
        };
        let mut publish = false;
        for account in accounts.into_iter().filter(|account| {
            account.upstream_provider == llm_access_core::store::ManagedAccountProvider::Grok
                && account.status == "active"
                && account.auto_reset_rate_limit_enabled
        }) {
            if !llm_access_cursor_protocol::grok_reset::grok_reset_status()
                .await
                .is_available()
            {
                return;
            }
            match resets.refresh(&account.name, true).await {
                Ok(updated) => publish |= grok::window_changed(&dispatch, &updated),
                Err(error) => tracing::warn!(account_name = %account.name, %error, "Grok automatic reset check failed"),
            }
        }
        if publish {
            if let Err(error) = dispatch.refresh_now().await {
                tracing::warn!(%error, "Grok window changed but dispatch reload failed");
            }
        }
        schedule.wait_policy().await;
    }
}

async fn run_account_snapshot_refresh_loop(
    grok_resets: Arc<llm_access::grok_reset_credit::GrokResetService>,
    accounts: Arc<dyn ManagedAccountStore>,
    credential_refresher: Arc<llm_access::managed_credential_refresh::ManagedCredentialRefresher>,
    dispatch: Arc<ManagedDispatchCache>,
    schedule: RefreshSchedule,
    allowed_upstreams: &'static [llm_access_core::store::ManagedAccountProvider],
) {
    loop {
        schedule.wait_inventory().await;
        let report = match llm_access::managed_snapshot_refresh::refresh_active_accounts_for(
            accounts.as_ref(),
            credential_refresher.as_ref(),
            Some(grok_resets.as_ref()),
            allowed_upstreams,
        )
        .await
        {
            Ok(report) => report,
            Err(error) => {
                tracing::warn!(%error, "failed to list accounts for Cursor snapshot refresh");
                continue;
            },
        };
        match dispatch.refresh_now().await {
            Ok(stats) => tracing::info!(
                attempted_accounts = report.attempted,
                refreshed_accounts = report.refreshed,
                failed_accounts = report.failed,
                dispatch_generation = stats.generation,
                advertised_models = stats.model_count,
                "completed Cursor/Grok account maintenance pass"
            ),
            Err(error) => tracing::warn!(
                %error,
                attempted_accounts = report.attempted,
                refreshed_accounts = report.refreshed,
                failed_accounts = report.failed,
                "account snapshots refreshed but Cursor dispatch rebuild failed; retaining last-good view"
            ),
        }
    }
}
