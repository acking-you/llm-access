//! Atomic OAuth/account transitions; account policy and routing keys stay put.

use anyhow::{bail, Context};
use llm_access_core::store::{native::ManagedAccountStore, ManagedAccount, NewManagedAccount};
use serde_json::{json, Value};
use sqlx_core::{query::query, row::Row, transaction::Transaction};
use sqlx_postgres::{PgRow, Postgres};

use super::PostgresControlRepository;
use crate::oauth::{OAuthBinding, OAuthCredential, OAuthProvider, OAuthSession};

#[cfg(test)]
#[path = "oauth_tests.rs"]
mod tests;

fn decode(row: &PgRow) -> anyhow::Result<OAuthSession> {
    let provider =
        serde_json::from_value::<OAuthProvider>(json!(row.try_get::<String, _>("provider")?))?;
    let name: Option<String> = row.try_get("bound_name")?;
    Ok(OAuthSession {
        id: row.try_get("id")?,
        provider,
        binding: name.map(|account_name| OAuthBinding {
            provider,
            account_name,
        }),
        last_account_name: row.try_get("last_account_name")?,
        status: row.try_get("status")?,
        metadata: row.try_get("metadata_json")?,
        checked_at_ms: row.try_get("checked_at_ms")?,
        last_error: row.try_get("last_error")?,
        revocation: row.try_get("revocation")?,
        created_at_ms: row.try_get("created_at_ms")?,
        updated_at_ms: row.try_get("updated_at_ms")?,
    })
}

impl PostgresControlRepository {
    fn oauth_scope(&self) -> &'static str {
        match self.managed_account_scope {
            llm_access_core::store::AccountScope::All | llm_access_core::store::AccountScope::Cursor => "cursor,grok",
            llm_access_core::store::AccountScope::Opencode => "",
        }
    }
    fn ensure_oauth_scope(&self, provider: OAuthProvider) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.oauth_scope()
                .split(',')
                .any(|name| name == provider.as_str()),
            "OAuth provider is outside this scope"
        );
        Ok(())
    }

    /// Look up the OAuth assigned to one exact routing-account key.
    pub async fn oauth_account_binding(&self, name: &str) -> anyhow::Result<Option<OAuthSession>> {
        let row = query(
            "SELECT id::text, provider, managed_account_name AS \
             bound_name,
            last_account_name, status, metadata_json, checked_at_ms, last_error, revocation, \
             created_at_ms, updated_at_ms
            FROM llm_oauth_sessions WHERE provider = ANY(string_to_array($2, ','))
            AND managed_account_name = $1",
        )
        .bind(name)
        .bind(self.oauth_scope())
        .fetch_optional(&self.client.pool)
        .await?;
        row.as_ref().map(decode).transpose()
    }
    /// Batch-read server-side inventory credentials without resolving proxies.
    /// Callers must project these through a non-secret view before
    /// serialization.
    pub async fn list_oauth_credentials(&self) -> anyhow::Result<Vec<OAuthCredential>> {
        query(
            "SELECT o.id::text, o.provider,
                o.managed_account_name AS bound_name,
                o.last_account_name, o.status, o.metadata_json, o.checked_at_ms, o.last_error,
                o.revocation, o.created_at_ms, o.updated_at_ms,
                COALESCE(u.auth_json, o.auth_json)::text AS auth_json
            FROM llm_oauth_sessions o
            LEFT JOIN llm_managed_accounts u ON u.account_id = o.managed_account_name
            WHERE o.provider = ANY(string_to_array($1, ',')) ORDER BY o.created_at_ms DESC, o.id",
        )
        .bind(self.oauth_scope())
        .fetch_all(&self.client.pool)
        .await?
        .iter()
        .map(|row| {
            Ok(OAuthCredential {
                session: decode(row)?,
                auth_json: row.try_get("auth_json")?,
                proxy: None,
            })
        })
        .collect()
    }

    /// Read the non-secret registry, including unbound and signed-out logins.
    pub async fn list_oauth_sessions(&self) -> anyhow::Result<Vec<OAuthSession>> {
        query(
            "SELECT id::text, provider, managed_account_name AS \
             bound_name,
                last_account_name, status, metadata_json, checked_at_ms, last_error, revocation,
                created_at_ms, updated_at_ms FROM llm_oauth_sessions WHERE provider = \
             ANY(string_to_array($1, ',')) ORDER BY created_at_ms DESC, id",
        )
        .bind(self.oauth_scope())
        .fetch_all(&self.client.pool)
        .await?
        .iter()
        .map(decode)
        .collect()
    }

    /// Obtain a credential on the server, consulting the account while bound.
    pub async fn oauth_credential(&self, id: &str) -> anyhow::Result<OAuthCredential> {
        let row = query(
            "SELECT o.id::text, o.provider,
                o.managed_account_name AS bound_name,
                o.last_account_name, o.status, o.metadata_json, o.checked_at_ms, o.last_error,
                o.revocation, o.created_at_ms, o.updated_at_ms,
                COALESCE(u.auth_json, o.auth_json)::text AS auth_json
            FROM llm_oauth_sessions o
            LEFT JOIN llm_managed_accounts u ON u.account_id = o.managed_account_name
            WHERE o.id = $1::uuid AND o.provider = ANY(string_to_array($2, ','))",
        )
        .bind(id)
        .bind(self.oauth_scope())
        .fetch_optional(&self.client.pool)
        .await?
        .context("OAuth session not found")?;
        let session = decode(&row)?;
        let proxy = if let Some(binding) = &session.binding {
            self.get_managed_account_credential(&binding.account_name)
                .await?
                .and_then(|credential| credential.proxy)
        } else {
            None
        };
        Ok(OAuthCredential {
            session,
            auth_json: row.try_get("auth_json")?,
            proxy,
        })
    }

    /// Persist a completed login without creating or changing a routing
    /// account.
    pub async fn create_oauth_session(
        &self,
        id: &str,
        provider: OAuthProvider,
        auth_json: &str,
        metadata: &Value,
        now: i64,
    ) -> anyhow::Result<OAuthSession> {
        self.create_oauth_session_with_account(id, provider, auth_json, metadata, now, None)
            .await
    }

    /// Persist a login and its optional managed-account binding in one
    /// transaction.
    pub async fn create_oauth_session_with_account(
        &self,
        id: &str,
        provider: OAuthProvider,
        auth_json: &str,
        metadata: &Value,
        now: i64,
        account: Option<&NewManagedAccount>,
    ) -> anyhow::Result<OAuthSession> {
        self.ensure_oauth_scope(provider)?;
        let auth: Value = serde_json::from_str(auth_json)?;
        if !auth.is_object() || auth.as_object().is_none_or(|object| object.is_empty()) {
            bail!("OAuth credential must be a nonempty JSON object");
        }
        let mut tx = self.client.pool.begin().await?;
        // A login-flow UUID doubles as an idempotency key when the receipt is lost.
        query(
            "INSERT INTO llm_oauth_sessions (id, provider, auth_json, metadata_json, \
             created_at_ms, updated_at_ms, login_auth_digest)
            VALUES ($1::uuid, $2, $3::jsonb, $4::jsonb, $5, $5, md5(($3::jsonb)::text)) ON \
             CONFLICT (id) DO NOTHING",
        )
        .bind(id)
        .bind(provider.as_str())
        .bind(auth_json)
        .bind(metadata)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        let matches: bool = query(
            "SELECT COALESCE(provider = $2 AND login_auth_digest = md5(($3::jsonb)::text), false) \
             FROM llm_oauth_sessions WHERE id = $1::uuid",
        )
        .bind(id)
        .bind(provider.as_str())
        .bind(auth_json)
        .fetch_one(&mut *tx)
        .await?
        .get(0);
        if !matches {
            bail!("OAuth login ID belongs to a different login");
        }
        if let Some(account) = account {
            anyhow::ensure!(
                self.managed_account_scope.allows(account.upstream_provider),
                "account provider is outside this scope"
            );
            anyhow::ensure!(
                provider.as_str() == account.upstream_provider.as_storage_str(),
                "OAuth provider does not match account"
            );
            let bound: Option<String> = query(
                "SELECT managed_account_name FROM llm_oauth_sessions WHERE id=$1::uuid FOR UPDATE",
            )
            .bind(id)
            .fetch_one(&mut *tx)
            .await?
            .get(0);
            if let Some(bound) = bound {
                anyhow::ensure!(
                    bound == account.name,
                    "OAuth is already bound to a different account"
                );
            } else {
                let session = OAuthSession {
                    id: id.to_string(),
                    provider,
                    binding: None,
                    last_account_name: None,
                    status: "active".into(),
                    metadata: metadata.clone(),
                    checked_at_ms: None,
                    last_error: None,
                    revocation: None,
                    created_at_ms: now,
                    updated_at_ms: now,
                };
                query("SAVEPOINT managed_account_save")
                    .execute(&mut *tx)
                    .await?;
                let saved = insert_managed_oauth_account(
                    &mut tx,
                    &OAuthCredential {
                        session,
                        auth_json: auth_json.to_string(),
                        proxy: None,
                    },
                    account,
                )
                .await;
                let save_state = if saved.is_ok() {
                    "saved"
                } else {
                    query("ROLLBACK TO SAVEPOINT managed_account_save")
                        .execute(&mut *tx)
                        .await?;
                    "failed"
                };
                query(
                    "UPDATE llm_oauth_sessions SET metadata_json=metadata_json || \
                     jsonb_build_object('account_save',jsonb_build_object('state',$2::text,'\
                     attempted_at_ms',$3::bigint)) WHERE id=$1::uuid",
                )
                .bind(id)
                .bind(save_state)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                query("RELEASE SAVEPOINT managed_account_save")
                    .execute(&mut *tx)
                    .await?;
            }
        }
        tx.commit().await?;
        Ok(self.oauth_credential(id).await?.session)
    }

    /// Create a new routing account and transfer one unbound login atomically.
    /// The original OAuth ID remains the only credential owner in the registry.
    pub async fn create_managed_account_from_oauth(
        &self,
        observed: &OAuthCredential,
        account: NewManagedAccount,
    ) -> anyhow::Result<ManagedAccount> {
        anyhow::ensure!(
            self.managed_account_scope.allows(account.upstream_provider),
            "account provider is outside this scope"
        );
        if observed.session.provider.as_str() != account.upstream_provider.as_storage_str() {
            bail!("OAuth provider does not match routing account");
        }
        let mut tx = self.client.pool.begin().await?;
        insert_managed_oauth_account(&mut tx, observed, &account).await?;
        tx.commit().await?;
        self.get_managed_account(&account.name)
            .await?
            .context("created routing account is unavailable")
    }

    /// Replace a binding in one transaction, keeping the displaced OAuth
    /// unbound.
    pub async fn replace_oauth_session(
        &self,
        old_id: &str,
        new_id: &str,
        now: i64,
    ) -> anyhow::Result<()> {
        if old_id == new_id {
            bail!("replacement OAuth must be different");
        }
        let mut tx = self.client.pool.begin().await?;
        let locked_account = lock_oauth_account(&mut tx, old_id, self.oauth_scope()).await?;
        // Stable ordering makes simultaneous replacements of the same logins serialize.
        let rows = query(
            "SELECT id::text, provider, managed_account_name AS \
             bound_name,
            last_account_name, status, metadata_json, checked_at_ms, last_error, revocation,
            created_at_ms, updated_at_ms, auth_json::text, account_status_before_logout FROM \
             llm_oauth_sessions
            WHERE id IN ($1::uuid, $2::uuid) AND provider = ANY(string_to_array($3, ',')) ORDER BY \
             id FOR UPDATE",
        )
        .bind(old_id)
        .bind(new_id)
        .bind(self.oauth_scope())
        .fetch_all(&mut *tx)
        .await?;
        let old = rows
            .iter()
            .find(|row| row.get::<String, _>("id") == old_id)
            .context("target OAuth not found")?;
        let new = rows
            .iter()
            .find(|row| row.get::<String, _>("id") == new_id)
            .context("replacement OAuth not found")?;
        let reactivate = old
            .try_get::<Option<String>, _>("account_status_before_logout")?
            .as_deref()
            == Some("active");
        let old = decode(old)?;
        self.ensure_oauth_scope(old.provider)?;
        verify_locked_binding(&old.binding, &locked_account)?;
        let next_auth: String = new.try_get("auth_json")?;
        let new = decode(new)?;
        self.ensure_oauth_scope(new.provider)?;
        let binding = old
            .binding
            .as_ref()
            .context("target OAuth is no longer bound")?;
        if old.provider != new.provider {
            bail!("OAuth provider does not match target account");
        }
        if new.binding.is_some() || new.status != "active" || next_auth == "{}" {
            bail!("replacement OAuth must be active and unbound");
        }
        let current = &locked_account
            .as_ref()
            .context("target account is not locked")?
            .1;
        query(
            "UPDATE llm_oauth_sessions SET managed_account_name = NULL,
            auth_json = $2::jsonb, updated_at_ms = $3 WHERE id = $1::uuid",
        )
        .bind(old_id)
        .bind(current)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        query(
            "UPDATE llm_oauth_sessions SET managed_account_name = $2,
            last_account_name = $2, auth_json = '{}'::jsonb, updated_at_ms = $3,
            metadata_json = metadata_json || jsonb_build_object('bound_at_ms', $3::bigint)
            WHERE id = $1::uuid",
        )
        .bind(new_id)
        .bind(&binding.account_name)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        write_bound_auth(
            &mut tx,
            binding,
            &next_auth,
            &new.metadata,
            AuthWrite::Replace {
                reactivate: old.status == "signed_out" && reactivate,
            },
            now,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Clear managed credentials atomically, preserving the associated account.
    /// The returned credential is used only for the provider's logout request.
    pub async fn logout_oauth_session(
        &self,
        id: &str,
        now: i64,
    ) -> anyhow::Result<OAuthCredential> {
        let mut credential = self.oauth_credential(id).await?;
        let mut tx = self.client.pool.begin().await?;
        let locked_account = lock_oauth_account(&mut tx, id, self.oauth_scope()).await?;
        let row = query(
            "SELECT id::text, provider, managed_account_name AS \
             bound_name,
            last_account_name, status, metadata_json, checked_at_ms, last_error, revocation,
            created_at_ms, updated_at_ms, auth_json::text FROM llm_oauth_sessions WHERE id = \
             $1::uuid FOR UPDATE",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        let session = decode(&row)?;
        verify_locked_binding(&session.binding, &locked_account)?;
        if session.status == "signed_out" {
            credential.auth_json = "{}".into();
        } else if let Some(binding) = &session.binding {
            credential.auth_json = locked_account
                .as_ref()
                .context("account is not locked")?
                .1
                .clone();
            query(
                "UPDATE llm_oauth_sessions SET account_status_before_logout =
                 (SELECT status FROM llm_managed_accounts WHERE account_id = $2) WHERE id = $1::uuid",
            )
            .bind(id)
            .bind(&binding.account_name)
            .execute(&mut *tx)
            .await?;
                write_bound_auth(&mut tx, binding, "{}", &session.metadata, AuthWrite::Logout, now)
                    .await?;
        } else {
            credential.auth_json = row.try_get("auth_json")?;
        }
        query(
            "UPDATE llm_oauth_sessions SET auth_json = '{}'::jsonb, status = 'signed_out',
            updated_at_ms = $2, revocation = COALESCE(revocation, 'pending') WHERE id = $1::uuid",
        )
        .bind(id)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        credential.session = session;
        Ok(credential)
    }

    /// Save the explicit provider revocation result after local logout commits.
    pub async fn set_oauth_revocation(
        &self,
        id: &str,
        outcome: &str,
        metadata: &Value,
    ) -> anyhow::Result<()> {
        query(
            "UPDATE llm_oauth_sessions SET revocation = $2,
            metadata_json = metadata_json || jsonb_strip_nulls($3::jsonb)
            WHERE id = $1::uuid AND status = 'signed_out' AND provider = ANY(string_to_array($4, \
             ','))",
        )
        .bind(id)
        .bind(outcome)
        .bind(metadata)
        .bind(self.oauth_scope())
        .execute(&self.client.pool)
        .await?;
        Ok(())
    }

    /// Save allowance/identity observations only if this is still the same
    /// login.
    pub async fn save_oauth_observation(
        &self,
        observed: &OAuthCredential,
        auth_json: &str,
        metadata: &Value,
        error: Option<&str>,
        now: i64,
    ) -> anyhow::Result<()> {
        self.ensure_oauth_scope(observed.session.provider)?;
        let mut tx = self.client.pool.begin().await?;
        let locked_account =
            lock_oauth_account(&mut tx, &observed.session.id, self.oauth_scope()).await?;
        let row = query(
            "SELECT provider, status, managed_account_name, auth_json::text
            FROM llm_oauth_sessions WHERE id = $1::uuid FOR UPDATE",
        )
        .bind(&observed.session.id)
        .fetch_one(&mut *tx)
        .await?;
        let bound: Option<String> = row.try_get("managed_account_name")?;
        if row.get::<String, _>("provider") != observed.session.provider.as_str()
            || row.get::<String, _>("status") != "active"
            || bound.as_deref()
                != observed
                    .session
                    .binding
                    .as_ref()
                    .map(|b| b.account_name.as_str())
        {
            bail!("OAuth changed during provider check");
        }
        verify_locked_binding(&observed.session.binding, &locked_account)?;
        if let Some(binding) = &observed.session.binding {
            let current = &locked_account.as_ref().context("account is not locked")?.1;
            if serde_json::from_str::<Value>(current)?
                != serde_json::from_str::<Value>(&observed.auth_json)?
            {
                bail!("OAuth credentials changed during provider check");
            }
            if auth_json != observed.auth_json {
                write_bound_auth(
                    &mut tx,
                    binding,
                    auth_json,
                    metadata,
                    AuthWrite::Refresh,
                    now,
                )
                .await?;
            }
        } else {
            let current: String = row.try_get("auth_json")?;
            if serde_json::from_str::<Value>(&current)?
                != serde_json::from_str::<Value>(&observed.auth_json)?
            {
                bail!("OAuth credentials changed during provider check");
            }
            query("UPDATE llm_oauth_sessions SET auth_json = $2::jsonb WHERE id = $1::uuid")
                .bind(&observed.session.id)
                .bind(auth_json)
                .execute(&mut *tx)
                .await?;
        }
        query(
            "UPDATE llm_oauth_sessions SET metadata_json = CASE WHEN $3::text IS NULL THEN \
             $2::jsonb || CASE WHEN metadata_json ? 'bound_at_ms' THEN \
             jsonb_build_object('bound_at_ms', metadata_json->'bound_at_ms') ELSE '{}'::jsonb END \
             ELSE metadata_json END,
            checked_at_ms = CASE WHEN $3::text IS NULL THEN $4 ELSE checked_at_ms END,
            last_error = $3, updated_at_ms = $4 WHERE id = $1::uuid",
        )
        .bind(&observed.session.id)
        .bind(metadata)
        .bind(error)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }
}


/// Native imports and deletion triggers already lock the account before its
/// OAuth row. Use the same order, then validate the binding after locking the
/// OAuth row: it may have changed while we were waiting for the account.
async fn lock_oauth_account(
    tx: &mut Transaction<'_, Postgres>,
    id: &str,
    scope: &str,
) -> anyhow::Result<Option<(OAuthBinding, String)>> {
    let row = query(
        "SELECT provider, managed_account_name AS name
        FROM llm_oauth_sessions WHERE id = $1::uuid AND provider = ANY(string_to_array($2, ','))",
    )
    .bind(id)
    .bind(scope)
    .fetch_one(&mut **tx)
    .await?;
    let Some(account_name) = row.try_get::<Option<String>, _>("name")? else {
        return Ok(None);
    };
    let binding = OAuthBinding {
        provider: serde_json::from_value(json!(row.try_get::<String, _>("provider")?))?,
        account_name,
    };
    let auth = lock_bound_auth(tx, &binding).await?;
    Ok(Some((binding, auth)))
}

fn verify_locked_binding(
    binding: &Option<OAuthBinding>,
    locked: &Option<(OAuthBinding, String)>,
) -> anyhow::Result<()> {
    if binding.as_ref() != locked.as_ref().map(|(binding, _)| binding) {
        bail!("OAuth binding changed while waiting for the account");
    }
    Ok(())
}

async fn lock_bound_auth(
    tx: &mut Transaction<'_, Postgres>,
    binding: &OAuthBinding,
) -> anyhow::Result<String> {
    let row =
            query(
                "SELECT auth_json::text FROM llm_managed_accounts WHERE account_id = $1 AND \
                 upstream_provider = $2 FOR UPDATE",
            )
            .bind(&binding.account_name)
            .bind(binding.provider.as_str())
            .fetch_optional(&mut **tx)
            .await?
    .context("bound OAuth account is missing or has changed provider")?;
    Ok(row.try_get(0)?)
}

enum AuthWrite {
    Replace { reactivate: bool },
    Logout,
    Refresh,
}

async fn write_bound_auth(
    tx: &mut Transaction<'_, Postgres>,
    binding: &OAuthBinding,
    auth: &str,
    metadata: &Value,
    mode: AuthWrite,
    now: i64,
) -> anyhow::Result<()> {
    let logout = matches!(mode, AuthWrite::Logout);
    let reactivate = matches!(mode, AuthWrite::Replace {
        reactivate: true
    });
    let refresh = matches!(mode, AuthWrite::Refresh);
    let email = metadata.get("email").and_then(Value::as_str);
    let subject = metadata.get("subject").and_then(Value::as_str);
            query(
                "UPDATE llm_managed_accounts SET auth_json = $2::jsonb,
                user_id = CASE WHEN $5 OR $8 THEN user_id ELSE $3 END,
                email = CASE WHEN $5 OR $8 THEN email ELSE $4 END,
                status = CASE WHEN $5 THEN 'disabled' WHEN $6 THEN 'active' ELSE status END,
                last_error = CASE WHEN $5 THEN 'OAuth signed out' ELSE NULL END,
                upstream_snapshot_json = CASE WHEN $8 THEN upstream_snapshot_json ELSE NULL END,
                upstream_snapshot_at_ms = CASE WHEN $8 THEN upstream_snapshot_at_ms ELSE NULL END,
                upstream_snapshot_error = CASE WHEN $8 THEN upstream_snapshot_error ELSE NULL END, \
                 updated_at_ms = $7 WHERE account_id = $1",
            )
            .bind(&binding.account_name)
            .bind(auth)
            .bind(subject)
            .bind(email)
            .bind(logout)
            .bind(reactivate)
            .bind(now)
            .bind(refresh)
            .execute(&mut **tx)
            .await?;
    Ok(())
}

async fn insert_managed_oauth_account(
    tx: &mut Transaction<'_, Postgres>,
    observed: &OAuthCredential,
    account: &NewManagedAccount,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        serde_json::from_str::<Value>(&account.auth_json)?
            == serde_json::from_str::<Value>(&observed.auth_json)?,
        "account credential does not match OAuth login"
    );
    let available = query(
        "SELECT id FROM llm_oauth_sessions WHERE id = $1::uuid AND provider = $2
             AND status = 'active' AND codex_account_name IS NULL AND managed_account_name IS NULL
             AND auth_json = $3::jsonb AND auth_json <> '{}'::jsonb FOR UPDATE",
    )
    .bind(&observed.session.id)
    .bind(observed.session.provider.as_str())
    .bind(&observed.auth_json)
    .fetch_optional(&mut **tx)
    .await?;
    if available.is_none() {
        bail!("OAuth changed or is no longer active and unbound");
    }
    query(
        "INSERT INTO llm_managed_accounts
             (account_id, upstream_provider, label, email, user_id, source, auth_json, status,
              request_max_concurrency, request_min_start_interval_ms, request_rpm_limit,
              proxy_mode, proxy_config_id, created_at_ms, updated_at_ms)
             VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, 'active', $8, $9, $10, $11, $12, $13, $13)",
    )
    .bind(&account.name)
    .bind(account.upstream_provider.as_storage_str())
    .bind(&account.label)
    .bind(&account.email)
    .bind(&account.user_id)
    .bind(&account.source)
    .bind(&account.auth_json)
    .bind(
        account
            .request_max_concurrency
            .map(i64::try_from)
            .transpose()?,
    )
    .bind(
        account
            .request_min_start_interval_ms
            .map(i64::try_from)
            .transpose()?,
    )
    .bind(i64::try_from(account.request_rpm_limit)?)
    .bind(&account.proxy_mode)
    .bind(&account.proxy_config_id)
    .bind(account.created_at_ms)
    .execute(&mut **tx)
    .await?;
    // The ordinary account-insert trigger registered a new empty binding.
    // Replace that registration inside this transaction, before publication.
    query("DELETE FROM llm_oauth_sessions WHERE managed_account_name = $1 AND id <> $2::uuid")
        .bind(&account.name)
        .bind(&observed.session.id)
        .execute(&mut **tx)
        .await?;
    query(
        "UPDATE llm_oauth_sessions SET managed_account_name = $2, last_account_name = $2,
             auth_json = '{}'::jsonb, updated_at_ms = $3,
             metadata_json = metadata_json || jsonb_build_object('bound_at_ms', $3::bigint)
             WHERE id = $1::uuid",
    )
    .bind(&observed.session.id)
    .bind(&account.name)
    .bind(account.created_at_ms)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
