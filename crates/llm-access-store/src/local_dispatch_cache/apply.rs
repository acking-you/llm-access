//! Mutation-site apply onto the in-process replica.

use llm_access_core::store::AdminKiroStatusCacheUpdate;

use super::{
    replica::{
        CodexRoutingEntry, KeyDispatchEntry, KiroRoutingEntry, TokenEntry, TokenPlane, Tombstone,
        TombstoneKey,
    },
    LocalDispatchCache, TokenApply,
};

impl LocalDispatchCache {
    /// Push a token+routing-field update from `save_*_auth_update`.
    pub fn apply_token_update(&self, update: TokenApply) {
        let seq = self.next_seq();
        self.rcu(|replica| {
            let entry = TokenEntry {
                auth_json: update.auth_json.clone(),
                updated_at_ms: update.updated_at_ms,
                apply_seq: seq,
            };
            let mut delta = TokenPlane::default();
            if super::replica::provider_is_kiro(update.provider) {
                if let Some(account) = replica.routing.kiro_accounts.get_mut(&update.account_name) {
                    account.status = update.status.clone();
                    account.last_error = update.last_error.clone();
                    account.last_refresh_at_ms = update.last_refresh_at_ms;
                    account.profile_arn =
                        update.profile_arn.clone().or(account.profile_arn.clone());
                    account.user_id = update.user_id.clone().or(account.user_id.clone());
                    account.account_updated_at_ms = update.updated_at_ms;
                    account.account_apply_seq = seq;
                }
                replica
                    .routing
                    .tombstones
                    .remove(&TombstoneKey::KiroAuth(update.account_name.clone()));
                replica
                    .routing
                    .tombstones
                    .remove(&TombstoneKey::KiroAccount(update.account_name.clone()));
                delta.kiro_auth.insert(update.account_name.clone(), entry);
            } else if super::replica::provider_is_codex(update.provider) {
                if let Some(account) = replica.routing.codex_accounts.get_mut(&update.account_name)
                {
                    account.status = update.status.clone();
                    account.last_error = update.last_error.clone();
                    account.last_refresh_at_ms = update.last_refresh_at_ms;
                    account.account_id = update.account_id.clone().or(account.account_id.clone());
                    account.account_updated_at_ms = update.updated_at_ms;
                    account.apply_seq = seq;
                    if let Some(expires) =
                        llm_access_core::store::codex_auth_access_token_expires_at_ms(
                            &update.auth_json,
                        )
                    {
                        account.access_expires_at_ms = Some(expires);
                    }
                }
                replica
                    .routing
                    .tombstones
                    .remove(&TombstoneKey::CodexAuth(update.account_name.clone()));
                replica
                    .routing
                    .tombstones
                    .remove(&TombstoneKey::CodexAccount(update.account_name.clone()));
                delta.codex_auth.insert(update.account_name.clone(), entry);
            }
            super::replica::merge_delta_tokens(replica, delta);
        });
    }

    /// Patch Kiro cached balance/status using the status-cache clock.
    pub fn apply_kiro_status(&self, update: AdminKiroStatusCacheUpdate) {
        let seq = self.next_seq();
        self.rcu(|replica| {
            if let Some(account) = replica.routing.kiro_accounts.get_mut(&update.account_name) {
                account.cached_balance = update.balance;
                account.cached_cache = Some(update.cache);
                account.status_refreshed_at_ms = update.refreshed_at_ms;
                account.status_apply_seq = seq;
                replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
            }
        });
    }

    /// Saturating-add flushed billable tokens for one key.
    pub fn apply_billable_delta(&self, key_id: &str, billable_tokens_delta: i64) {
        if billable_tokens_delta == 0 {
            return;
        }
        self.rcu(|replica| {
            if let Some(key) = replica.routing.keys_by_id.get_mut(key_id) {
                key.billable_tokens_used = key
                    .billable_tokens_used
                    .saturating_add(billable_tokens_delta.max(0));
                replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
            }
        });
    }

    /// Insert or replace a key. Clears any tombstone for that id/hash.
    pub fn apply_key_upsert(&self, entry: KeyDispatchEntry) {
        self.rcu(|replica| {
            replica
                .routing
                .tombstones
                .remove(&TombstoneKey::KeyId(entry.key_id.clone()));
            replica
                .routing
                .tombstones
                .remove(&TombstoneKey::KeyHash(entry.key_hash.clone()));
            if let Some(previous) = replica.routing.keys_by_id.get(&entry.key_id) {
                if previous.key_hash != entry.key_hash {
                    replica.routing.keys_by_hash.remove(&previous.key_hash);
                }
            }
            replica
                .routing
                .keys_by_hash
                .insert(entry.key_hash.clone(), entry.key_id.clone());
            replica
                .routing
                .keys_by_id
                .insert(entry.key_id.clone(), entry);
            replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
        });
    }

    /// Drop a key and write tombstones.
    pub fn apply_key_delete(&self, key_id: &str, key_hash: &str, deleted_at_ms: i64) {
        let seq = self.next_seq();
        self.rcu(|replica| {
            replica.routing.keys_by_id.remove(key_id);
            replica.routing.keys_by_hash.remove(key_hash);
            let tombstone = Tombstone {
                deleted_at_ms,
                apply_seq: seq,
            };
            replica
                .routing
                .tombstones
                .insert(TombstoneKey::KeyId(key_id.to_string()), tombstone);
            replica
                .routing
                .tombstones
                .insert(TombstoneKey::KeyHash(key_hash.to_string()), tombstone);
            replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
        });
    }

    /// Insert or replace a Kiro account and clear tombstones.
    pub fn apply_kiro_account_upsert(&self, entry: KiroRoutingEntry, token: Option<TokenEntry>) {
        self.rcu(|replica| {
            replica
                .routing
                .tombstones
                .remove(&TombstoneKey::KiroAccount(entry.account_name.clone()));
            replica
                .routing
                .tombstones
                .remove(&TombstoneKey::KiroAuth(entry.account_name.clone()));
            let name = entry.account_name.clone();
            replica.routing.kiro_accounts.insert(name.clone(), entry);
            if let Some(token) = token {
                replica.tokens.kiro_auth.insert(name, token);
                replica.tokens.token_epoch = replica.tokens.token_epoch.saturating_add(1);
            }
            replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
        });
    }

    /// Insert or replace a Codex account and clear tombstones.
    pub fn apply_codex_account_upsert(&self, entry: CodexRoutingEntry, token: Option<TokenEntry>) {
        self.rcu(|replica| {
            replica
                .routing
                .tombstones
                .remove(&TombstoneKey::CodexAccount(entry.account_name.clone()));
            replica
                .routing
                .tombstones
                .remove(&TombstoneKey::CodexAuth(entry.account_name.clone()));
            let name = entry.account_name.clone();
            replica.routing.codex_accounts.insert(name.clone(), entry);
            if let Some(token) = token {
                replica.tokens.codex_auth.insert(name, token);
                replica.tokens.token_epoch = replica.tokens.token_epoch.saturating_add(1);
            }
            replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
        });
    }

    /// Drop a Kiro or Codex account and write tombstones.
    pub fn apply_account_delete(&self, provider: &str, account_name: &str, deleted_at_ms: i64) {
        let seq = self.next_seq();
        let tombstone = Tombstone {
            deleted_at_ms,
            apply_seq: seq,
        };
        self.rcu(|replica| {
            if super::replica::provider_is_kiro(provider) {
                replica.routing.kiro_accounts.remove(account_name);
                replica.tokens.kiro_auth.remove(account_name);
                replica
                    .routing
                    .tombstones
                    .insert(TombstoneKey::KiroAccount(account_name.to_string()), tombstone);
                replica
                    .routing
                    .tombstones
                    .insert(TombstoneKey::KiroAuth(account_name.to_string()), tombstone);
            } else if super::replica::provider_is_codex(provider) {
                replica.routing.codex_accounts.remove(account_name);
                replica.tokens.codex_auth.remove(account_name);
                replica
                    .routing
                    .tombstones
                    .insert(TombstoneKey::CodexAccount(account_name.to_string()), tombstone);
                replica
                    .routing
                    .tombstones
                    .insert(TombstoneKey::CodexAuth(account_name.to_string()), tombstone);
            }
            replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
            replica.tokens.token_epoch = replica.tokens.token_epoch.saturating_add(1);
        });
    }

    /// Merge a full hydrate snapshot.
    pub fn apply_hydrate_full(
        &self,
        incoming: super::replica::DispatchReplica,
        hydrate_started_at_ms: i64,
    ) {
        self.rcu(|replica| {
            super::replica::merge_hydrate_full(replica, incoming, hydrate_started_at_ms);
        });
        self.ready.store(true, std::sync::atomic::Ordering::Release);
    }

    /// Merge an incremental token delta.
    pub fn apply_token_delta(&self, incoming: TokenPlane) {
        self.rcu(|replica| {
            super::replica::merge_delta_tokens(replica, incoming);
        });
    }
}
