//! Low-frequency Cursor/Grok identity, model, quota, and billing snapshots.
//!
//! These refreshes never run on the request path and never require Valkey.
//! Expiring OAuth credentials are rotated before upstream metadata requests.

use llm_access_core::store::{
    AdminCursorAccount, AdminCursorAccountPatch, AdminCursorAccountStore,
};

use crate::cursor_credential_refresh::CursorCredentialRefresher;

/// Summary of one serial low-frequency account maintenance pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CursorSnapshotRefreshReport {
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
    store: &dyn AdminCursorAccountStore,
    credential_refresher: &CursorCredentialRefresher,
    name: &str,
) -> anyhow::Result<AdminCursorAccount> {
    let refreshed = match async {
        let credential = credential_refresher.credential_for_snapshot(name).await?;
        fetch_snapshot_with_auth_retry(credential_refresher, credential).await
    }
    .await
    {
        Ok(refreshed) => refreshed,
        Err(error) => {
            store
                .patch_admin_cursor_account(name, AdminCursorAccountPatch {
                    upstream_snapshot_error: Some(Some(summarize_error(&error.to_string()))),
                    updated_at_ms: now_ms(),
                    ..AdminCursorAccountPatch::default()
                })
                .await?;
            return Err(error);
        },
    };
    let updated_at_ms = now_ms();
    store
        .patch_admin_cursor_account(name, AdminCursorAccountPatch {
            email: Some(refreshed.email),
            user_id: Some(refreshed.user_id),
            upstream_snapshot: Some(Some(refreshed.snapshot)),
            upstream_snapshot_at_ms: Some(Some(updated_at_ms)),
            upstream_snapshot_error: Some(None),
            updated_at_ms,
            ..AdminCursorAccountPatch::default()
        })
        .await?
        .ok_or_else(|| anyhow::anyhow!("Cursor account not found"))
}

async fn fetch_snapshot_with_auth_retry(
    credential_refresher: &CursorCredentialRefresher,
    credential: llm_access_core::store::AdminCursorAccountCredential,
) -> anyhow::Result<llm_access_cursor_protocol::account_snapshot::RefreshedAdminCursorSnapshot> {
    match llm_access_cursor_protocol::account_snapshot::fetch_admin_cursor_snapshot(&credential)
        .await
    {
        Ok(snapshot) => Ok(snapshot),
        Err(error)
            if llm_access_cursor_protocol::account_snapshot::is_snapshot_authentication_error(
                &error,
            ) =>
        {
            let rejected =
                llm_access_cursor_protocol::managed_auth::decode_admin_credential(&credential)?;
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
            let refreshed_credential = llm_access_core::store::AdminCursorAccountCredential {
                name: credential.name,
                upstream_provider: refreshed.credential.upstream,
                auth_json: refreshed.auth_json,
                proxy: refreshed.credential.proxy,
            };
            llm_access_cursor_protocol::account_snapshot::fetch_admin_cursor_snapshot(
                &refreshed_credential,
            )
            .await
        },
        Err(error) => Err(error),
    }
}

/// Refresh every active account once, serially. The standalone data plane
/// owns the long timer and follows this pass with a dispatch rebuild so newly
/// discovered model entitlements become visible atomically.
pub async fn refresh_active_accounts(
    store: &dyn AdminCursorAccountStore,
    credential_refresher: &CursorCredentialRefresher,
) -> anyhow::Result<CursorSnapshotRefreshReport> {
    let accounts = store.list_admin_cursor_accounts().await?;
    let mut report = CursorSnapshotRefreshReport::default();
    for account in accounts
        .into_iter()
        .filter(|account| account.status == "active")
    {
        report.attempted = report.attempted.saturating_add(1);
        match refresh_account(store, credential_refresher, &account.name).await {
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use llm_access_core::store::EmptyAdminCursorAccountStore;

    use super::{refresh_active_accounts, CursorSnapshotRefreshReport};
    use crate::cursor_credential_refresh::CursorCredentialRefresher;

    #[tokio::test]
    async fn empty_refresh_pass_has_stable_zero_summary() {
        let store = Arc::new(EmptyAdminCursorAccountStore);
        let refresher = CursorCredentialRefresher::new(store.clone());
        let report = refresh_active_accounts(store.as_ref(), refresher.as_ref())
            .await
            .expect("empty refresh pass");
        assert_eq!(report, CursorSnapshotRefreshReport::default());
    }
}
