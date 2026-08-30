//! Postgres-backed Cursor OAuth account pool.

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context;
use llm_access_cursor_protocol::providers::cursor::{
    account_registry::CursorAccountRegistry,
    auth::{StoredCursorAccount, StoredCursorAccounts, StoredCursorAuth},
};
use native_tls::TlsConnector;
use postgres::Client;
use postgres_native_tls::MakeTlsConnector;
use serde_json::Value;

/// Durable Cursor account registry stored in the llm-access control database.
pub struct PostgresCursorAccountRegistry {
    database_url: String,
}

impl PostgresCursorAccountRegistry {
    /// Connect using the same Neon/Postgres URL as the rest of llm-access.
    pub fn new(database_url: impl Into<String>) -> Self {
        Self {
            database_url: database_url.into(),
        }
    }

    fn with_client<T>(
        &self,
        purpose: &str,
        action: impl FnOnce(&mut Client) -> anyhow::Result<T> + Send,
    ) -> anyhow::Result<T>
    where
        T: Send,
    {
        let database_url = self.database_url.clone();
        let purpose = purpose.to_string();
        let panic_purpose = purpose.clone();
        std::thread::scope(|scope| {
            let handle = scope.spawn(move || {
                let native_tls = TlsConnector::builder()
                    .build()
                    .context("build TLS connector for Cursor account pool")?;
                let tls = MakeTlsConnector::new(native_tls);
                let mut client = Client::connect(&database_url, tls).with_context(|| {
                    format!("connect postgres Cursor account pool for {purpose}")
                })?;
                action(&mut client)
            });
            match handle.join() {
                Ok(result) => result,
                Err(_) => anyhow::bail!("Cursor account-pool worker panicked for {panic_purpose}"),
            }
        })
    }

    /// Import the local CLI login when Postgres has no account rows yet.
    pub fn seed_from_cli_if_empty(&self) -> anyhow::Result<bool> {
        let existing = self.load()?.unwrap_or_default();
        if existing
            .accounts
            .iter()
            .any(|account| !account.auth.access_token.trim().is_empty())
        {
            return Ok(false);
        }
        let profiles = llm_access_cursor_protocol::providers::cursor::auth::list_cursor_accounts()?;
        let mut accounts = Vec::new();
        let mut active_id = None;
        for profile in profiles {
            if profile.auth.access_token.trim().is_empty() {
                continue;
            }
            if profile.active {
                active_id = Some(profile.id.clone());
            }
            accounts.push(StoredCursorAccount {
                id: profile.id,
                label: profile.label.or(profile.auth.email.clone()),
                auth: StoredCursorAuth {
                    access_token: profile.auth.access_token,
                    refresh_token: profile.auth.refresh_token,
                    api_key: profile.auth.api_key,
                },
            });
        }
        if accounts.is_empty() {
            return Ok(false);
        }
        if active_id.is_none() {
            active_id = accounts.first().map(|account| account.id.clone());
        }
        self.save(&StoredCursorAccounts {
            active_id,
            accounts,
        })?;
        Ok(true)
    }
}

impl CursorAccountRegistry for PostgresCursorAccountRegistry {
    fn load(&self) -> anyhow::Result<Option<StoredCursorAccounts>> {
        self.with_client("load", |client| {
            let rows = client.query(
                "SELECT account_id, label, email, source, selected, auth_json
                 FROM llm_cursor_accounts
                 ORDER BY account_id",
                &[],
            )?;
            if rows.is_empty() {
                return Ok(None);
            }
            let mut accounts = Vec::new();
            let mut active_id = None;
            for row in rows {
                let account_id: String = row.get("account_id");
                let selected: bool = row.get("selected");
                let auth_json: Value = row.get("auth_json");
                let auth: StoredCursorAuth =
                    serde_json::from_value(auth_json).context("decode Cursor account auth_json")?;
                if selected {
                    active_id = Some(account_id.clone());
                }
                accounts.push(StoredCursorAccount {
                    id: account_id,
                    label: row.get("label"),
                    auth,
                });
            }
            Ok(Some(StoredCursorAccounts {
                active_id,
                accounts,
            }))
        })
    }

    fn save(&self, stored: &StoredCursorAccounts) -> anyhow::Result<()> {
        let now = now_ms();
        self.with_client("save", |client| {
            let mut tx = client.transaction()?;
            tx.execute("DELETE FROM llm_cursor_accounts", &[])?;
            for account in &stored.accounts {
                if account.id.trim().is_empty() || account.auth.access_token.trim().is_empty() {
                    continue;
                }
                let selected = stored.active_id.as_deref() == Some(account.id.as_str());
                let auth_json = serde_json::to_value(&account.auth)
                    .context("encode Cursor account auth_json")?;
                tx.execute(
                    "INSERT INTO llm_cursor_accounts (
                        account_id, label, email, user_id, source, selected, auth_json,
                        created_at_ms, updated_at_ms
                     ) VALUES ($1, $2, $3, NULL, $4, $5, $6, $7, $7)",
                    &[
                        &account.id,
                        &account.label,
                        &account.label,
                        &"postgres",
                        &selected,
                        &auth_json,
                        &now,
                    ],
                )?;
            }
            tx.commit()?;
            Ok(())
        })
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}
