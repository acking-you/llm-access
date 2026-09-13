//! Grok Build allowance reset orchestration shared by admin and maintenance.

use std::sync::Arc;

use llm_access_core::store::{
    GrokResetClaim, GrokResetClaimResult, GrokResetCredit, GrokResetCreditStore, GrokResetOutcome,
    GrokResetUsage, ManagedAccount, ManagedAccountCredential, ManagedAccountProvider,
    ManagedAccountStore,
};
use llm_access_cursor_protocol::{
    grok_reset::{grok_reset_status, GrokResetClient},
    managed_auth::decode_admin_credential,
};
use serde::Serialize;
use tokio::sync::Mutex;

use crate::{
    managed_credential_refresh::ManagedCredentialRefresher,
    managed_snapshot_refresh::refresh_account_with_credential,
};

/// Coordinates fresh account reads and durable single-use redemption.
pub struct GrokResetService {
    accounts: Arc<dyn ManagedAccountStore>,
    refresher: Arc<ManagedCredentialRefresher>,
    claims: Arc<dyn GrokResetCreditStore>,
    // Maintenance is already serial. Share this lock with manual operations so
    // their snapshots and redemption observations cannot overtake each other.
    operation: Mutex<()>,
}

/// Admin-visible outcome of one requested redemption.
#[derive(Debug, Serialize)]
pub struct GrokResetResult {
    /// Persisted upstream outcome.
    pub code: GrokResetOutcome,
    /// Whether the result was replayed without submission.
    pub replayed: bool,
    /// Sanitized outcome summary.
    pub message: String,
    /// Latest available account snapshot.
    pub account: ManagedAccount,
}

impl GrokResetService {
    /// Assemble the shared coordinator with durable claim storage.
    pub fn new(
        accounts: Arc<dyn ManagedAccountStore>,
        refresher: Arc<ManagedCredentialRefresher>,
        claims: Arc<dyn GrokResetCreditStore>,
    ) -> Arc<Self> {
        Arc::new(Self {
            accounts,
            refresher,
            claims,
            operation: Mutex::new(()),
        })
    }

    async fn ensure_grok(&self, name: &str) -> anyhow::Result<ManagedAccount> {
        let account = self
            .accounts
            .get_managed_account(name)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Grok account not found"))?;
        anyhow::ensure!(
            account.upstream_provider == ManagedAccountProvider::Grok,
            "Reset credits are only supported for Grok Build accounts"
        );
        Ok(account)
    }

    /// Read fresh inventory and allowance. Automatic use is limited to an
    /// explicitly enabled, active Grok Build account and a complete snapshot.
    pub async fn refresh(&self, name: &str, automatic: bool) -> anyhow::Result<ManagedAccount> {
        self.ensure_grok(name).await?;
        let _lock = self.operation.lock().await;
        let started = now_ms();
        let (account, credential) =
            refresh_account_with_credential(self.accounts.as_ref(), &self.refresher, name).await?;
        // Ordinary account refresh still updates identity/models/allowance when
        // reset is disabled. Never enter claim processing with stale cards.
        if !grok_reset_status().await.is_available() {
            return Ok(account);
        }
        let Some(usage) = reset_usage(&account, started) else {
            return Ok(account);
        };
        let Some(user_id) = upstream_user_id(&account) else {
            return Ok(account);
        };
        self.claims
            .observe_grok_reset_usage(user_id, &usage)
            .await?;
        if !automatic {
            return Ok(account);
        }
        let Some(credit) = automatic_credit(&account, now_ms()) else {
            return Ok(account);
        };
        let credit_id = credit.id.clone();
        let result = self
            .consume_fresh(
                account,
                credential,
                usage,
                &credit_id,
                uuid::Uuid::new_v4().to_string(),
                "automatic".into(),
                true,
            )
            .await?;
        if let Some(result) = &result {
            if result.code == GrokResetOutcome::Completed {
                tracing::info!(
                    account_name = name,
                    replayed = result.replayed,
                    "Grok automatic allowance reset accepted"
                );
            } else {
                tracing::warn!(account_name = name, outcome = ?result.code, replayed = result.replayed, message = %result.message, "Grok automatic allowance reset was not confirmed");
            }
        }
        match result {
            Some(result) => Ok(result.account),
            None => self.ensure_grok(name).await,
        }
    }

    /// Manual redemption always identifies one card and a caller-stable key.
    pub async fn consume(
        &self,
        name: &str,
        credit_id: &str,
        idempotency_key: String,
        actor: String,
    ) -> anyhow::Result<GrokResetResult> {
        let status = grok_reset_status().await;
        anyhow::ensure!(status.is_available(), status.message());
        self.ensure_grok(name).await?;
        let _lock = self.operation.lock().await;
        let started = now_ms();
        let (account, credential) =
            refresh_account_with_credential(self.accounts.as_ref(), &self.refresher, name).await?;
        let usage = reset_usage(&account, started)
            .ok_or_else(|| anyhow::anyhow!("Fresh Grok billing allowance is unavailable"))?;
        if let Some(user_id) = upstream_user_id(&account) {
            self.claims
                .observe_grok_reset_usage(user_id, &usage)
                .await?;
        }
        self.consume_fresh(account, credential, usage, credit_id, idempotency_key, actor, false)
            .await?
            .ok_or_else(|| {
                anyhow::anyhow!("A Grok reset is pending; wait for allowance to refresh")
            })
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "One fresh snapshot and explicit redemption identity are passed together to the \
                  claim boundary"
    )]
    async fn consume_fresh(
        &self,
        account: ManagedAccount,
        credential: ManagedAccountCredential,
        usage: GrokResetUsage,
        credit_id: &str,
        idempotency_key: String,
        actor: String,
        automatic: bool,
    ) -> anyhow::Result<Option<GrokResetResult>> {
        let user_id = upstream_user_id(&account)
            .ok_or_else(|| anyhow::anyhow!("Grok upstream user identity is unavailable"))?
            .to_owned();
        let inventory = account
            .upstream_snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.reset_credits.as_ref());
        let available = inventory.is_some_and(|inventory| {
            inventory
                .credits
                .iter()
                .any(|credit| credit.id == credit_id && credit.is_available(now_ms()))
        });
        // Recheck current configuration and binding after the network read.
        let current = self.ensure_grok(&account.name).await?;
        let current_credential = self
            .accounts
            .get_managed_account_credential(&account.name)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Grok account removed during reset preparation"))?;
        anyhow::ensure!(
            current_credential.auth_json == credential.auth_json
                && current_credential.upstream_provider == credential.upstream_provider,
            "Grok credentials changed during reset preparation"
        );
        let enabled = !automatic
            || (current.auto_reset_rate_limit_enabled
                && below_threshold(&usage, current.auto_reset_rate_limit_threshold_percent));
        let claim = GrokResetClaim {
            allow_new: current.status == "active"
                && enabled
                && available
                && usage.used_percent > 0.0,
            account_name: account.name.clone(),
            user_id: user_id.clone(),
            credit_id: credit_id.to_owned(),
            idempotency_key,
            actor,
            usage,
        };
        let client = GrokResetClient::new(&credential)?;
        let auth = decode_admin_credential(&credential)?;
        match self.claims.claim_grok_reset(&claim).await? {
            GrokResetClaimResult::Claimed => {},
            GrokResetClaimResult::Replay {
                outcome,
                message,
            } => {
                return Ok(Some(GrokResetResult {
                    code: outcome,
                    replayed: true,
                    message,
                    account,
                }));
            },
            GrokResetClaimResult::Busy if automatic => return Ok(None),
            GrokResetClaimResult::Busy => {
                anyhow::bail!("A Grok reset is pending; wait for allowance to refresh")
            },
            GrokResetClaimResult::Conflict => anyhow::bail!(
                "Reset idempotency key is already bound to a different account or card"
            ),
            GrokResetClaimResult::Unavailable if automatic => return Ok(None),
            GrokResetClaimResult::Unavailable => anyhow::bail!(
                "Reset requires an active account, used allowance, and an unexpired available card"
            ),
        }
        let (outcome, message) = match client.redeem(&auth.access_token, credit_id).await {
            Ok(()) => (
                GrokResetOutcome::Completed,
                "Grok accepted the reset; allowance refresh may take a moment".to_owned(),
            ),
            Err(error) => (
                if error.definitely_rejected() {
                    GrokResetOutcome::Failed
                } else {
                    GrokResetOutcome::Uncertain
                },
                error.to_string(),
            ),
        };
        // Persist before follow-up reads. Losing this write leaves a pending
        // claim, which is intentionally never submitted again.
        self.claims
            .finish_grok_reset(&user_id, credit_id, outcome, &message)
            .await?;
        let started = now_ms();
        let account = match refresh_account_with_credential(
            self.accounts.as_ref(),
            &self.refresher,
            &account.name,
        )
        .await
        {
            Ok((refreshed, _)) => {
                if upstream_user_id(&refreshed) == Some(user_id.as_str()) {
                    if let Some(usage) = reset_usage(&refreshed, started) {
                        self.claims
                            .observe_grok_reset_usage(&user_id, &usage)
                            .await?;
                    }
                }
                refreshed
            },
            Err(error) => {
                tracing::warn!(account_name = %account.name, %error, "Grok reset finished but snapshot refresh failed");
                account
            },
        };
        Ok(Some(GrokResetResult {
            code: outcome,
            replayed: false,
            message,
            account,
        }))
    }
}

fn upstream_user_id(account: &ManagedAccount) -> Option<&str> {
    account
        .upstream_snapshot
        .as_ref()?
        .identity
        .user_id
        .as_deref()
        .filter(|id| !id.is_empty())
}

fn reset_usage(account: &ManagedAccount, observed_at_ms: i64) -> Option<GrokResetUsage> {
    if account.upstream_provider != ManagedAccountProvider::Grok
        || account.upstream_snapshot_error.is_some()
    {
        return None;
    }
    let usage = account.upstream_snapshot.as_ref()?.usage.as_ref()?;
    let usage = GrokResetUsage {
        observed_at_ms,
        used_percent: usage.credit_usage_percent?,
        period_start: usage.period_start.clone()?,
        period_end: usage.period_end.clone()?,
    };
    usage.validate().ok()?;
    let (start, end) = usage.period_bounds()?;
    if !(start..end).contains(&observed_at_ms) {
        return None;
    }
    Some(usage)
}

fn below_threshold(usage: &GrokResetUsage, threshold: u64) -> bool {
    (1..=100).contains(&threshold)
        && usage.used_percent > 0.0
        && 100.0 - usage.used_percent < threshold as f64
}

fn automatic_credit(account: &ManagedAccount, now: i64) -> Option<&GrokResetCredit> {
    if account.status != "active" || !account.auto_reset_rate_limit_enabled {
        return None;
    }
    if !below_threshold(
        &reset_usage(account, now)?,
        account.auto_reset_rate_limit_threshold_percent,
    ) {
        return None;
    }
    account
        .upstream_snapshot
        .as_ref()?
        .reset_credits
        .as_ref()?
        .credits
        .iter()
        .filter(|credit| credit.is_available(now))
        .min_by(|left, right| {
            left.expires_at_ms
                .cmp(&right.expires_at_ms)
                .then_with(|| left.id.cmp(&right.id))
        })
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[cfg(test)]
mod tests;

#[async_trait::async_trait]
impl crate::managed_snapshot_refresh::AccountSnapshotRefresh for GrokResetService {
    async fn refresh(
        &self,
        name: &str,
        automatic: bool,
    ) -> anyhow::Result<llm_access_core::store::ManagedAccount> {
        self.refresh(name, automatic).await
    }
}
