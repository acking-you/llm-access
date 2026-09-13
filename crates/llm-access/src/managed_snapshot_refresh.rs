//! Low-frequency Cursor/Grok identity, model, quota, and billing snapshots.
//!
//! These refreshes never run on the request path and never require Valkey.
//! Expiring OAuth credentials are rotated before upstream metadata requests.

use llm_access_core::store::{ManagedAccount, ManagedAccountPatch, ManagedAccountStore};

use crate::managed_credential_refresh::ManagedCredentialRefresher;

/// Summary of one serial low-frequency account maintenance pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ManagedSnapshotRefreshReport {
    /// Active accounts considered by the pass.
    pub attempted: usize,
    /// Accounts whose upstream snapshot was replaced.
    pub refreshed: usize,
    /// Accounts that retained their last-good snapshot after an upstream error.
    pub failed: usize,
}

/// Refresh one stored account while retaining its last-good snapshot if the
/// upstream provider is temporarily unavailable.
pub async fn refresh_account(
    store: &dyn ManagedAccountStore,
    credential_refresher: &ManagedCredentialRefresher,
    name: &str,
) -> anyhow::Result<ManagedAccount> {
    Ok(refresh_account_with_credential(store, credential_refresher, name)
        .await?
        .0)
}

pub(crate) async fn refresh_account_with_credential(
    store: &dyn ManagedAccountStore,
    credential_refresher: &ManagedCredentialRefresher,
    name: &str,
) -> anyhow::Result<(ManagedAccount, llm_access_core::store::ManagedAccountCredential)> {
    let mut credential = credential_refresher.credential_for_snapshot(name).await?;
    let refreshed =
        match fetch_snapshot_with_auth_retry(credential_refresher, &mut credential).await {
            Ok(refreshed) => refreshed,
            Err(error) => {
                store
                    .patch_managed_account(name, ManagedAccountPatch {
                        expected_auth_json: Some(credential.auth_json.clone()),
                        upstream_snapshot_error: Some(Some(summarize_error(&error.to_string()))),
                        updated_at_ms: now_ms(),
                        ..ManagedAccountPatch::default()
                    })
                    .await?;
                return Err(error);
            },
        };
    let updated_at_ms = now_ms();
    let account = store
        .patch_managed_account(name, ManagedAccountPatch {
            expected_auth_json: Some(credential.auth_json.clone()),
            email: Some(refreshed.email),
            user_id: Some(refreshed.user_id),
            upstream_snapshot: Some(Some(refreshed.snapshot)),
            upstream_snapshot_at_ms: Some(Some(updated_at_ms)),
            upstream_snapshot_error: Some(None),
            updated_at_ms,
            ..ManagedAccountPatch::default()
        })
        .await?
        .ok_or_else(|| anyhow::anyhow!("Cursor account changed during snapshot refresh"))?;
    Ok((account, credential))
}

async fn fetch_snapshot_with_auth_retry(
    credential_refresher: &ManagedCredentialRefresher,
    credential: &mut llm_access_core::store::ManagedAccountCredential,
) -> anyhow::Result<llm_access_managed_protocol::account_snapshot::RefreshedManagedAccountSnapshot>
{
    match fetch_snapshot(credential).await {
        Ok(snapshot) => Ok(snapshot),
        Err(error)
            if llm_access_managed_protocol::account_snapshot::is_snapshot_authentication_error(
                &error,
            ) =>
        {
            let rejected =
                llm_access_managed_protocol::managed_auth::decode_admin_credential(credential)?;
            let refreshed = credential_refresher
                .refresh_rejected(&credential.name, &rejected.access_token)
                .await?
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "managed {} credential `{}` was rejected and could not be refreshed",
                        credential.upstream_provider.as_storage_str(),
                        credential.name
                    )
                })?;
            credential.auth_json = refreshed.auth_json;
            credential.proxy = refreshed.credential.proxy;
            fetch_snapshot(credential).await
        },
        Err(error) => Err(error),
    }
}

/// Refresh every active account once, serially. The standalone data plane
/// owns the long timer and follows this pass with a dispatch rebuild so newly
/// discovered model entitlements become visible atomically.
pub async fn refresh_active_accounts(
    store: &dyn ManagedAccountStore,
    credential_refresher: &ManagedCredentialRefresher,
    grok_resets: Option<&dyn AccountSnapshotRefresh>,
) -> anyhow::Result<ManagedSnapshotRefreshReport> {
    refresh_active_accounts_for(store, credential_refresher, grok_resets, &[
        llm_access_core::store::ManagedAccountProvider::Cursor,
        llm_access_core::store::ManagedAccountProvider::Grok,
        llm_access_core::store::ManagedAccountProvider::GrokBot,
        llm_access_core::store::ManagedAccountProvider::Antigravity,
    ])
    .await
}

/// Refresh only the provider accounts owned by one data-plane binary.
pub async fn refresh_active_accounts_for(
    store: &dyn ManagedAccountStore,
    credential_refresher: &ManagedCredentialRefresher,
    grok_resets: Option<&dyn AccountSnapshotRefresh>,
    allowed_upstreams: &[llm_access_core::store::ManagedAccountProvider],
) -> anyhow::Result<ManagedSnapshotRefreshReport> {
    let accounts = store.list_managed_accounts().await?;
    let mut report = ManagedSnapshotRefreshReport::default();
    for account in accounts.into_iter().filter(|account| {
        account.status == "active" && allowed_upstreams.contains(&account.upstream_provider)
    }) {
        report.attempted = report.attempted.saturating_add(1);
        let refreshed = if let Some(resets) = grok_resets.filter(|_| {
            account.upstream_provider == llm_access_core::store::ManagedAccountProvider::Grok
        }) {
            resets.refresh(&account.name, true).await
        } else {
            refresh_account(store, credential_refresher, &account.name).await
        };
        match refreshed {
            Ok(_) => {
                report.refreshed = report.refreshed.saturating_add(1);
                tracing::info!(
                    account_name = %account.name,
                    upstream = account.upstream_provider.as_storage_str(),
                    "refreshed Cursor/Grok upstream account snapshot"
                );
            },
            Err(error) => {
                report.failed = report.failed.saturating_add(1);
                tracing::warn!(
                    %error,
                    account_name = %account.name,
                    upstream = account.upstream_provider.as_storage_str(),
                    "failed to refresh Cursor/Grok upstream account snapshot"
                );
            },
        }
    }
    Ok(report)
}

fn summarize_error(error: &str) -> String {
    error
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(512)
        .collect()
}

fn now_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};

    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

pub(crate) async fn fetch_snapshot(
    credential: &llm_access_core::store::ManagedAccountCredential,
) -> anyhow::Result<llm_access_managed_protocol::account_snapshot::RefreshedManagedAccountSnapshot>
{
    if credential.upstream_provider == llm_access_core::store::ManagedAccountProvider::Antigravity {
        llm_access_antigravity_protocol::account_snapshot::fetch_snapshot(credential).await
    } else {
        #[cfg(feature = "cursor-providers")]
        {
            llm_access_cursor_protocol::account_snapshot::fetch_snapshot(credential).await
        }
        #[cfg(not(feature = "cursor-providers"))]
        {
            anyhow::bail!("account provider is not enabled in this data plane")
        }
    }
}

/// Optional provider-owned account maintenance operation.
#[async_trait::async_trait]
pub trait AccountSnapshotRefresh: Send + Sync {
    /// Refresh one account, allowing its configured automatic maintenance.
    async fn refresh(
        &self,
        name: &str,
        automatic: bool,
    ) -> anyhow::Result<llm_access_core::store::ManagedAccount>;
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use llm_access_core::store::EmptyManagedAccountStore;

    use super::{refresh_active_accounts, ManagedSnapshotRefreshReport};
    use crate::managed_credential_refresh::ManagedCredentialRefresher;

    #[tokio::test]
    async fn empty_refresh_pass_has_stable_zero_summary() {
        let store = Arc::new(EmptyManagedAccountStore);
        let refresher = ManagedCredentialRefresher::new(store.clone());
        let report = refresh_active_accounts(store.as_ref(), refresher.as_ref(), None)
            .await
            .expect("empty refresh pass");
        assert_eq!(report, ManagedSnapshotRefreshReport::default());
    }
}
