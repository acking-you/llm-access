//! `DispatchSource` adapter. The actor talks only to this type, never to SQL.

use std::sync::{Arc, Weak};

use anyhow::Context;
use async_trait::async_trait;
use llm_access_core::store::{PROVIDER_CODEX, PROVIDER_KIRO};

use super::super::PostgresControlRepository;
use crate::local_dispatch_cache::{AccountAuthRow, DispatchReplica, DispatchSource, TokenPlane};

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

    async fn current_generations(&self) -> anyhow::Result<(i64, i64)> {
        let Some(repo) = self.repo.upgrade() else {
            return Ok((0, 0));
        };
        Ok((
            repo.current_dispatch_generation(PROVIDER_KIRO).await,
            repo.current_dispatch_generation(PROVIDER_CODEX).await,
        ))
    }

    async fn load_shared_replica(&self) -> anyhow::Result<Option<DispatchReplica>> {
        let Some(repo) = self.repo.upgrade() else {
            return Ok(None);
        };
        repo.load_dispatch_replica_from_valkey().await
    }

    async fn load_shared_token_plane(&self) -> anyhow::Result<Option<TokenPlane>> {
        let Some(repo) = self.repo.upgrade() else {
            return Ok(None);
        };
        repo.load_dispatch_token_plane_from_valkey().await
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

    async fn load_token_delta(&self, since_ms: i64) -> anyhow::Result<TokenPlane> {
        let repo = self
            .repo
            .upgrade()
            .context("postgres control repository dropped during token reconcile")?;
        match repo.load_dispatch_token_delta_from_valkey(since_ms).await {
            Ok(Some(plane)) => Ok(plane),
            Ok(None) => repo.load_dispatch_token_delta(since_ms).await,
            Err(err) => Err(err).context("token dirty zset read failed"),
        }
    }

    async fn load_token_plane(&self) -> anyhow::Result<TokenPlane> {
        let repo = self
            .repo
            .upgrade()
            .context("postgres control repository dropped during token full scan")?;
        let mut replica = DispatchReplica::default();
        repo.load_auth_plane(&mut replica).await?;
        Ok(replica.tokens)
    }

    async fn mirror_replica(&self, replica: &DispatchReplica) -> anyhow::Result<()> {
        let Some(repo) = self.repo.upgrade() else {
            return Ok(());
        };
        repo.mirror_dispatch_replica(replica).await;
        Ok(())
    }
}
