//! Mutation-site apply onto the in-process replica.

use llm_access_core::store::AdminKiroStatusCacheUpdate;

use super::{
    replica::{
        drop_account_from_selected_names, fanout_selected_account_names, AnthropicChannelEntry,
        CodexRoutingEntry, GroupEntry, KeyDispatchEntry, KeyRoutePolicy, KiroRoutingEntry,
        TokenEntry, TokenPlane, Tombstone, TombstoneKey,
    },
    LocalDispatchCache, TokenApply,
};
use crate::records::RuntimeConfigRecord;

impl LocalDispatchCache {
    /// Push a token+routing-field update from `save_*_auth_update`.
    pub fn apply_token_update(&self, update: TokenApply) {
        let seq = self.next_seq();
        self.rcu(|replica| {
            let entry = TokenEntry {
                auth_json: update.auth_json.clone(),
                updated_at_ms: update.updated_at_ms,
                apply_seq: seq,
                last_access_ms: 0,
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
        self.advance_last_token_seen_ms(update.updated_at_ms);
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
    pub fn apply_key_upsert(&self, mut entry: KeyDispatchEntry) {
        let seq = self.next_seq();
        entry.apply_seq = seq;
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

    /// Apply one key plus its selected account views/tokens in a single RCU.
    pub fn apply_lazy_slice(
        &self,
        mut key: KeyDispatchEntry,
        kiro: Vec<(KiroRoutingEntry, Option<TokenEntry>)>,
        codex: Vec<(CodexRoutingEntry, Option<TokenEntry>)>,
    ) {
        let seq = self.next_seq();
        key.apply_seq = seq;
        self.rcu(|replica| {
            replica
                .routing
                .tombstones
                .remove(&TombstoneKey::KeyId(key.key_id.clone()));
            replica
                .routing
                .tombstones
                .remove(&TombstoneKey::KeyHash(key.key_hash.clone()));
            if let Some(previous) = replica.routing.keys_by_id.get(&key.key_id) {
                if previous.key_hash != key.key_hash {
                    replica.routing.keys_by_hash.remove(&previous.key_hash);
                }
            }
            replica
                .routing
                .keys_by_hash
                .insert(key.key_hash.clone(), key.key_id.clone());
            replica.routing.keys_by_id.insert(key.key_id.clone(), key);
            let mut token_changed = false;
            for (mut entry, mut token) in kiro {
                entry.account_apply_seq = seq;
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
                if let Some(token) = token.as_mut() {
                    token.apply_seq = seq;
                }
                if let Some(token) = token {
                    replica.tokens.kiro_auth.insert(name, token);
                    token_changed = true;
                }
            }
            for (mut entry, mut token) in codex {
                entry.apply_seq = seq;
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
                if let Some(token) = token.as_mut() {
                    token.apply_seq = seq;
                }
                if let Some(token) = token {
                    replica.tokens.codex_auth.insert(name, token);
                    token_changed = true;
                }
            }
            if token_changed {
                replica.tokens.token_epoch = replica.tokens.token_epoch.saturating_add(1);
            }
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
    pub fn apply_kiro_account_upsert(
        &self,
        mut entry: KiroRoutingEntry,
        mut token: Option<TokenEntry>,
    ) {
        let seq = self.next_seq();
        entry.account_apply_seq = seq;
        if let Some(token) = token.as_mut() {
            token.apply_seq = seq;
        }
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
            fanout_selected_account_names(
                &mut replica.routing,
                llm_access_core::store::PROVIDER_KIRO,
            );
            replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
        });
    }

    /// Insert or replace a Codex account and clear tombstones.
    pub fn apply_codex_account_upsert(
        &self,
        mut entry: CodexRoutingEntry,
        mut token: Option<TokenEntry>,
    ) {
        let seq = self.next_seq();
        entry.apply_seq = seq;
        if let Some(token) = token.as_mut() {
            token.apply_seq = seq;
        }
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
            fanout_selected_account_names(
                &mut replica.routing,
                llm_access_core::store::PROVIDER_CODEX,
            );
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
            drop_account_from_selected_names(&mut replica.routing, provider, account_name);
            replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
            replica.tokens.token_epoch = replica.tokens.token_epoch.saturating_add(1);
        });
    }

    /// Insert or replace an account group and fan-out selected names.
    pub fn apply_group_upsert(
        &self,
        group_id: String,
        account_names: Vec<String>,
        updated_at_ms: i64,
    ) {
        let seq = self.next_seq();
        self.rcu(|replica| {
            replica
                .routing
                .tombstones
                .remove(&TombstoneKey::Group(group_id.clone()));
            replica
                .routing
                .groups_by_id
                .insert(group_id.clone(), GroupEntry {
                    account_names: account_names.clone(),
                    updated_at_ms,
                    apply_seq: seq,
                });
            for key in replica.routing.keys_by_id.values_mut() {
                if key.account_group_id.as_deref() == Some(group_id.as_str()) {
                    key.selected_account_names = account_names.clone();
                }
            }
            replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
        });
    }

    /// Drop a group, tombstone it, and fan-out keys that pointed at it.
    pub fn apply_group_delete(&self, provider: &str, group_id: &str, deleted_at_ms: i64) {
        let seq = self.next_seq();
        self.rcu(|replica| {
            replica.routing.groups_by_id.remove(group_id);
            replica.routing.tombstones.insert(
                TombstoneKey::Group(group_id.to_string()),
                Tombstone {
                    deleted_at_ms,
                    apply_seq: seq,
                },
            );
            for key in replica.routing.keys_by_id.values_mut() {
                if key.account_group_id.as_deref() == Some(group_id) {
                    key.account_group_id = None;
                    if key.route_strategy != "fixed" {
                        key.uses_default_account_pool = true;
                    } else {
                        key.selected_account_names.clear();
                    }
                }
            }
            fanout_selected_account_names(&mut replica.routing, provider);
            replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
        });
    }

    /// Insert or replace a direct Anthropic channel.
    pub fn apply_anthropic_channel_upsert(&self, mut entry: AnthropicChannelEntry) {
        let seq = self.next_seq();
        entry.apply_seq = seq;
        self.rcu(|replica| {
            replica
                .routing
                .tombstones
                .remove(&TombstoneKey::Channel(entry.channel_name.clone()));
            replica
                .routing
                .anthropic_channels
                .insert(entry.channel_name.clone(), entry);
            replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
        });
    }

    /// Drop a direct Anthropic channel.
    pub fn apply_anthropic_channel_delete(&self, channel_name: &str, deleted_at_ms: i64) {
        let seq = self.next_seq();
        self.rcu(|replica| {
            replica.routing.anthropic_channels.remove(channel_name);
            replica.routing.tombstones.insert(
                TombstoneKey::Channel(channel_name.to_string()),
                Tombstone {
                    deleted_at_ms,
                    apply_seq: seq,
                },
            );
            replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
        });
    }

    /// Replace runtime config and restamp key policy timeouts / kmodels.
    pub fn apply_runtime_config(&self, runtime: RuntimeConfigRecord) {
        if runtime.dispatch_cache_max_bytes > 0 {
            self.set_max_bytes(runtime.dispatch_cache_max_bytes.max(0) as u64);
        }
        self.rcu(|replica| {
            stamp_runtime_policy(&mut replica.routing.keys_by_id, &runtime);
            replica.routing.runtime = runtime;
            replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
        });
    }

    /// Patch Codex `auth_refresh_enabled` without touching Token Plane.
    pub fn apply_codex_auth_refresh_enabled(
        &self,
        account_name: &str,
        enabled: bool,
        updated_at_ms: i64,
    ) {
        let seq = self.next_seq();
        self.rcu(|replica| {
            if let Some(account) = replica.routing.codex_accounts.get_mut(account_name) {
                account.auth_refresh_enabled = enabled;
                account.account_updated_at_ms = updated_at_ms;
                account.apply_seq = seq;
                replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
            }
        });
    }

    /// Admin Codex refresh: clear routing last_error, write last_refresh.
    pub fn apply_codex_admin_refresh(
        &self,
        account_name: &str,
        last_refresh_at_ms: i64,
        updated_at_ms: i64,
    ) {
        let seq = self.next_seq();
        self.rcu(|replica| {
            if let Some(account) = replica.routing.codex_accounts.get_mut(account_name) {
                account.last_error = None;
                account.last_refresh_at_ms = Some(last_refresh_at_ms);
                account.account_updated_at_ms = updated_at_ms;
                account.apply_seq = seq;
                replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
            }
        });
    }

    /// Full-scan token plane: merge incoming, drop PG-missing rows without
    /// local seq.
    pub fn apply_token_full_scan(&self, incoming: TokenPlane) {
        let newest = newest_token_ms(&incoming);
        self.rcu(|replica| {
            let incoming_kiro: Vec<String> = incoming.kiro_auth.keys().cloned().collect();
            let incoming_codex: Vec<String> = incoming.codex_auth.keys().cloned().collect();
            super::replica::merge_delta_tokens(replica, incoming);
            replica.tokens.kiro_auth.retain(|name, entry| {
                incoming_kiro
                    .iter()
                    .any(|incoming_name| incoming_name == name)
                    || entry.apply_seq > 0
            });
            replica.tokens.codex_auth.retain(|name, entry| {
                incoming_codex
                    .iter()
                    .any(|incoming_name| incoming_name == name)
                    || entry.apply_seq > 0
            });
        });
        self.advance_last_token_seen_ms(newest);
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
        self.hydrated
            .store(true, std::sync::atomic::Ordering::Release);
        self.hydrates
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|value| value.as_millis().min(i64::MAX as u128) as i64)
            .unwrap_or(0);
        self.last_hydrate_ms.store(
            now.saturating_sub(hydrate_started_at_ms).max(0) as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
        let newest = {
            let replica = self.replica.load();
            replica
                .tokens
                .kiro_auth
                .values()
                .chain(replica.tokens.codex_auth.values())
                .map(|entry| entry.updated_at_ms)
                .max()
                .unwrap_or(0)
        };
        self.advance_last_token_seen_ms(newest);
    }

    /// Merge an incremental token delta.
    pub fn apply_token_delta(&self, incoming: TokenPlane) {
        let newest = newest_token_ms(&incoming);
        self.rcu(|replica| {
            super::replica::merge_delta_tokens(replica, incoming);
        });
        self.advance_last_token_seen_ms(newest);
    }
}

fn newest_token_ms(plane: &TokenPlane) -> i64 {
    plane
        .kiro_auth
        .values()
        .chain(plane.codex_auth.values())
        .map(|entry| entry.updated_at_ms)
        .max()
        .unwrap_or(0)
}

fn stamp_runtime_policy(
    keys: &mut std::collections::HashMap<String, KeyDispatchEntry>,
    runtime: &RuntimeConfigRecord,
) {
    for key in keys.values_mut() {
        stamp_key_runtime_policy(&mut key.policy, runtime);
    }
}

pub(crate) fn stamp_key_runtime_policy(policy: &mut KeyRoutePolicy, runtime: &RuntimeConfigRecord) {
    policy.upstream_headers_timeout_ms = runtime.kiro_upstream_headers_timeout_ms.max(0) as u64;
    policy.stream_idle_timeout_ms = runtime.kiro_stream_idle_timeout_ms.max(0) as u64;
    policy.cache_kmodels_json = runtime.kiro_cache_kmodels_json.clone();
    if policy.cache_policy_json.is_empty() || policy.cache_policy_json == "{}" {
        policy.cache_policy_json = runtime.kiro_cache_policy_json.clone();
    }
    policy.context_usage_min_request_tokens =
        runtime.kiro_context_usage_min_request_tokens.max(0) as u64;
    policy.compact_trigger_tokens = runtime.kiro_compact_trigger_tokens.max(0) as u64;
    policy.prefix_cache_mode = runtime.kiro_prefix_cache_mode.clone();
    policy.prefix_cache_max_tokens = runtime.kiro_prefix_cache_max_tokens.max(0) as u64;
    policy.prefix_cache_entry_ttl_seconds =
        runtime.kiro_prefix_cache_entry_ttl_seconds.max(0) as u64;
    policy.conversation_anchor_max_entries =
        runtime.kiro_conversation_anchor_max_entries.max(0) as u64;
    policy.conversation_anchor_ttl_seconds =
        runtime.kiro_conversation_anchor_ttl_seconds.max(0) as u64;
    policy.status_refresh_interval_seconds =
        runtime.kiro_status_refresh_max_interval_seconds.max(0) as u64;
}
