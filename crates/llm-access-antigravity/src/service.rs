//! Independent Antigravity bootstrap and account maintenance.
use std::sync::Arc;

use anyhow::Context;
use llm_access_core::store::ManagedAccountStore;

use crate::config::ServeConfig;
/// Start only Antigravity routes, registry and account maintenance.
pub async fn serve(config: ServeConfig) -> anyhow::Result<()> {
    let (state, repository, interval) = llm_access::managed_data_plane::service::initialize(
        &config,
        llm_access::AccountScope::Antigravity,
        "antigravity",
    )
    .await?;
    let accounts = repository.clone() as Arc<dyn ManagedAccountStore>;
    let refresher = state.credential_refresher.clone();
    let dispatch = state.dispatch.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(interval).await;
            if let Err(error) = llm_access::managed_snapshot_refresh::refresh_active_accounts_for(
                accounts.as_ref(),
                refresher.as_ref(),
                None,
                llm_access::AccountScope::Antigravity.allowed_upstreams(),
            )
            .await
            {
                tracing::warn!(%error,"Antigravity account maintenance failed");
            }
            if let Err(error) = dispatch.refresh_now().await {
                tracing::warn!(%error,"Antigravity dispatch refresh failed");
            }
        }
    });
    let admin = llm_access::antigravity_admin_router(state.admin.clone()).merge(
        llm_access::oauth::router(repository, llm_access::oauth::OAuthAdminPlane::Antigravity),
    );
    let usage = state.usage.clone();
    let router = llm_access::managed_data_plane::http::router(
        state,
        admin,
        Arc::new(llm_access_antigravity_protocol::registry::Registry::new()),
    );
    llm_access::allocator::collect_process_allocator();
    let listener = tokio::net::TcpListener::bind(config.bind)
        .await
        .context("bind Antigravity gateway")?;
    let result =
        axum::serve(listener, router.into_make_service_with_connect_info::<std::net::SocketAddr>())
            .with_graceful_shutdown(llm_access::shutdown_signal())
            .await
            .context("serve Antigravity gateway");
    usage.shutdown().await;
    result
}
