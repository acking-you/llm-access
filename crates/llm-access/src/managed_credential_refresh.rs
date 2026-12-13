//! Account-scoped single-flight refresh for managed Cursor and Grok
//! credentials.

use std::sync::Arc;

use llm_access_core::store::{ManagedAccountCredential, ManagedAccountPatch, ManagedAccountStore};
use llm_access_managed_protocol::{
    managed_auth::{decode_admin_credential, encode_refreshed_auth_json},
    provider::ManagedCredential,
};
use tokio::sync::Mutex;

/// Backend selected at compile time for managed account refresh.
pub trait CredentialRefreshBackend: Send + Sync {
    /// Refresh one managed provider credential.
    fn refresh(
        &self,
        credential: ManagedCredential,
        original_auth_json: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<ManagedCredential>>> + Send;
}

/// Production refresh implementation for managed providers.
pub struct ProviderCredentialRefreshBackend;

impl CredentialRefreshBackend for ProviderCredentialRefreshBackend {
    async fn refresh(
        &self,
        credential: ManagedCredential,
        original_auth_json: &str,
    ) -> anyhow::Result<Option<ManagedCredential>> {
        if credential.upstream == llm_access_core::store::ManagedAccountProvider::Opencode {
            return Ok(None);
        }
        #[cfg(feature = "cursor-providers")]
        {
            llm_access_cursor_protocol::managed_auth::refresh_managed_auth_json(
                original_auth_json,
                credential,
            )
            .await
        }
        #[cfg(not(feature = "cursor-providers"))]
        {
            let _ = original_auth_json;
            anyhow::bail!("account provider is not enabled in this data plane")
        }
    }
}

/// Refreshed credential together with the exact control-plane JSON persisted
/// for it.
#[derive(Debug, Clone)]
pub struct RefreshedManagedCredential {
    /// Provider-ready credential.
    pub credential: ManagedCredential,
    /// Updated credential JSON used to refresh local dispatch snapshots.
    pub auth_json: String,
}

/// Small process-local coordinator; Postgres is touched only during token
/// rotation.
pub struct ManagedCredentialRefresher<B = ProviderCredentialRefreshBackend> {
    store: Arc<dyn ManagedAccountStore>,
    backend: Arc<B>,
}

impl ManagedCredentialRefresher {
    /// Create a coordinator over the shared durable account store.
    pub fn new(store: Arc<dyn ManagedAccountStore>) -> Arc<Self> {
        Self::with_backend(store, Arc::new(ProviderCredentialRefreshBackend))
    }
}

impl<B: CredentialRefreshBackend> ManagedCredentialRefresher<B> {
    fn with_backend(store: Arc<dyn ManagedAccountStore>, backend: Arc<B>) -> Arc<Self> {
        Arc::new(Self {
            store,
            backend,
        })
    }

    /// Refresh a credential rejected by the provider, deduplicating concurrent
    /// 401s.
    pub async fn refresh_rejected(
        &self,
        account_name: &str,
        rejected_access_token: &str,
    ) -> anyhow::Result<Option<RefreshedManagedCredential>> {
        let account_lock = self.account_lock(account_name)?;
        let _guard = account_lock.lock().await;
        let persisted = self.load(account_name).await?;
        let current = decode_admin_credential(&persisted)?;
        if current.access_token != rejected_access_token {
            return Ok(Some(RefreshedManagedCredential {
                credential: current,
                auth_json: persisted.auth_json,
            }));
        }
        self.refresh_and_persist(persisted, current).await
    }

    /// Return a credential suitable for a metadata snapshot, refreshing near
    /// expiry first.
    pub async fn credential_for_snapshot(
        &self,
        account_name: &str,
    ) -> anyhow::Result<ManagedAccountCredential> {
        let account_lock = self.account_lock(account_name)?;
        let _guard = account_lock.lock().await;
        let persisted = self.load(account_name).await?;
        let current = decode_admin_credential(&persisted)?;
        if !credential_needs_refresh(&current) {
            return Ok(persisted);
        }
        let refreshed = self
            .refresh_and_persist(persisted.clone(), current)
            .await?
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "managed {} credential `{account_name}` is near expiry and has no valid \
                     refresh token",
                    persisted.upstream_provider.as_storage_str()
                )
            })?;
        Ok(ManagedAccountCredential {
            name: account_name.to_string(),
            upstream_provider: refreshed.credential.upstream,
            auth_json: refreshed.auth_json,
            proxy: refreshed.credential.proxy,
        })
    }

    fn account_lock(&self, account_name: &str) -> anyhow::Result<Arc<Mutex<()>>> {
        llm_access_support::refresh_lock::account_refresh_lock("cursor", account_name)
    }

    async fn load(&self, account_name: &str) -> anyhow::Result<ManagedAccountCredential> {
        self.store
            .get_managed_account_credential(account_name)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Cursor account `{account_name}` no longer exists"))
    }

    async fn refresh_and_persist(
        &self,
        persisted: ManagedAccountCredential,
        current: ManagedCredential,
    ) -> anyhow::Result<Option<RefreshedManagedCredential>> {
        let Some(refreshed) = self.backend.refresh(current, &persisted.auth_json).await? else {
            return Ok(None);
        };
        let auth_json = encode_refreshed_auth_json(&persisted.auth_json, &refreshed)?;
        self.store
            .patch_managed_account(&persisted.name, ManagedAccountPatch {
                expected_auth_json: Some(persisted.auth_json.clone()),
                auth_json: Some(auth_json.clone()),
                last_error: Some(None),
                updated_at_ms: now_ms(),
                ..ManagedAccountPatch::default()
            })
            .await?
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Cursor account `{}` disappeared during credential refresh",
                    persisted.name
                )
            })?;
        tracing::info!(
            account_name = %persisted.name,
            upstream = refreshed.upstream.as_storage_str(),
            "refreshed and persisted managed Cursor/Grok credential"
        );
        Ok(Some(RefreshedManagedCredential {
            credential: refreshed,
            auth_json,
        }))
    }
}

fn now_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};

    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

fn credential_needs_refresh(credential: &ManagedCredential) -> bool {
    if credential.upstream == llm_access_core::store::ManagedAccountProvider::Opencode {
        return false;
    }
    #[cfg(feature = "cursor-providers")]
    {
        llm_access_cursor_protocol::managed_auth::credential_needs_refresh(credential)
    }
    #[cfg(not(feature = "cursor-providers"))]
    {
        false
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex as StdMutex,
    };

    use llm_access_core::store::{ManagedAccount, ManagedAccountProvider, NewManagedAccount};

    use super::*;

    struct MemoryAccountStore {
        credential: StdMutex<ManagedAccountCredential>,
        patches: AtomicUsize,
    }

    impl MemoryAccountStore {
        fn new(credential: ManagedAccountCredential) -> Arc<Self> {
            Arc::new(Self {
                credential: StdMutex::new(credential),
                patches: AtomicUsize::new(0),
            })
        }

        fn account(&self) -> ManagedAccount {
            let credential = self.credential.lock().expect("credential lock");
            ManagedAccount {
                name: credential.name.clone(),
                upstream_provider: credential.upstream_provider,
                label: None,
                email: None,
                user_id: None,
                status: "active".into(),
                source: "test".into(),
                has_access_token: true,
                request_max_concurrency: None,
                request_min_start_interval_ms: None,
                request_rpm_limit: 30,
                auto_reset_rate_limit_enabled: false,
                auto_reset_rate_limit_threshold_percent: 3,
                proxy_mode: "inherit".into(),
                proxy_config_id: None,
                last_error: None,
                upstream_snapshot: None,
                upstream_snapshot_at_ms: None,
                upstream_snapshot_error: None,
                created_at_ms: 1,
                updated_at_ms: 1,
            }
        }
    }

    impl llm_access_core::store::native::ManagedAccountStore for MemoryAccountStore {
        async fn list_managed_accounts(&self) -> anyhow::Result<Vec<ManagedAccount>> {
            Ok(vec![self.account()])
        }

        async fn get_managed_account(&self, name: &str) -> anyhow::Result<Option<ManagedAccount>> {
            Ok((self.account().name == name).then(|| self.account()))
        }

        async fn get_managed_account_credential(
            &self,
            name: &str,
        ) -> anyhow::Result<Option<ManagedAccountCredential>> {
            let credential = self.credential.lock().expect("credential lock").clone();
            Ok((credential.name == name).then_some(credential))
        }

        async fn create_managed_account(
            &self,
            _account: NewManagedAccount,
        ) -> anyhow::Result<ManagedAccount> {
            anyhow::bail!("not used")
        }

        async fn patch_managed_account(
            &self,
            name: &str,
            patch: ManagedAccountPatch,
        ) -> anyhow::Result<Option<ManagedAccount>> {
            let mut credential = self.credential.lock().expect("credential lock");
            if credential.name != name {
                return Ok(None);
            }
            if let Some(auth_json) = patch.auth_json {
                credential.auth_json = auth_json;
            }
            self.patches.fetch_add(1, Ordering::SeqCst);
            drop(credential);
            Ok(Some(self.account()))
        }

        async fn delete_managed_account(
            &self,
            _name: &str,
        ) -> anyhow::Result<Option<ManagedAccount>> {
            Ok(None)
        }
    }

    struct RecordingRefreshBackend {
        calls: AtomicUsize,
    }

    impl CredentialRefreshBackend for RecordingRefreshBackend {
        async fn refresh(
            &self,
            mut credential: ManagedCredential,
            _original_auth_json: &str,
        ) -> anyhow::Result<Option<ManagedCredential>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            tokio::task::yield_now().await;
            credential.access_token = "new-access".into();
            credential.refresh_token = Some("new-refresh".into());
            credential.expires_at_ms = Some(u64::MAX);
            Ok(Some(credential))
        }
    }

    #[tokio::test]
    async fn concurrent_401_refreshes_rotate_and_persist_once() {
        let store = MemoryAccountStore::new(ManagedAccountCredential {
            name: "grok-a".into(),
            upstream_provider: ManagedAccountProvider::Grok,
            auth_json: r#"{"access":"old-access","refresh":"old-refresh","expires_at_ms":1}"#
                .into(),
            proxy: None,
        });
        let backend = Arc::new(RecordingRefreshBackend {
            calls: AtomicUsize::new(0),
        });
        let refresher = ManagedCredentialRefresher::with_backend(store.clone(), backend.clone());

        let (first, second) = tokio::join!(
            refresher.refresh_rejected("grok-a", "old-access"),
            refresher.refresh_rejected("grok-a", "old-access"),
        );
        let first = first.expect("first refresh").expect("first credential");
        let second = second.expect("second refresh").expect("second credential");

        assert_eq!(first.credential.access_token, "new-access");
        assert_eq!(second.credential.access_token, "new-access");
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
        assert_eq!(store.patches.load(Ordering::SeqCst), 1);
        let persisted: serde_json::Value =
            serde_json::from_str(&store.credential.lock().expect("credential lock").auth_json)
                .expect("persisted json");
        assert_eq!(persisted["access"], "new-access");
        assert_eq!(persisted["refresh"], "new-refresh");
        assert_eq!(persisted["expires_at_ms"], u64::MAX);
    }
}
