//! Mutation-site apply onto the in-process replica.

use llm_access_core::store::AdminKiroStatusCacheUpdate;

use super::{
    replica::{
        AnthropicChannelEntry, CodexRoutingEntry, GroupEntry, KeyDispatchEntry, KeyRoutePolicy,
        KiroRoutingEntry, TokenEntry, TokenPlane, Tombstone,
    },
    LocalDispatchCache, TokenApply,
};
use crate::records::RuntimeConfigRecord;

impl LocalDispatchCache {
    /// Push a token+routing-field update from `save_*_auth_update`.
    pub fn apply_token_update(&self, update: TokenApply) {
        if update.status != llm_access_core::store::KEY_STATUS_ACTIVE
            || (super::replica::provider_is_kiro(update.provider)
                && kiro_auth_disabled(&update.auth_json))
        {
            self.apply_account_delete(update.provider, &update.account_name, update.updated_at_ms);
            self.advance_last_token_seen_ms(update.updated_at_ms);
            return;
        }
        self.touch_tokens(update.provider, std::slice::from_ref(&update.account_name));
        let auth_json: std::sync::Arc<str> = update.auth_json.into();
        let mut route_missing = false;
        self.rcu_with_seq(|replica, seq| {
            let entry = TokenEntry {
                auth_json: std::sync::Arc::clone(&auth_json),
                updated_at_ms: update.updated_at_ms,
                apply_seq: seq,
            };
            let mut delta = TokenPlane::default();
            if super::replica::provider_is_kiro(update.provider) {
                if let Some(account) = replica.routing.kiro_accounts.get_mut(&update.account_name) {
                    if super::replica::clock_ge(
                        update.updated_at_ms,
                        seq,
                        account.account_updated_at_ms,
                        account.account_apply_seq,
                    ) {
                        account.status = update.status.clone();
                        account.last_error = update.last_error.clone();
                        account.last_refresh_at_ms = update.last_refresh_at_ms;
                        account.profile_arn =
                            update.profile_arn.clone().or(account.profile_arn.clone());
                        account.user_id = update.user_id.clone().or(account.user_id.clone());
                        account.account_updated_at_ms = update.updated_at_ms;
                        account.account_apply_seq = seq;
                    }
                } else {
                    route_missing = true;
                }
                delta.kiro_auth.insert(update.account_name.clone(), entry);
            } else if super::replica::provider_is_codex(update.provider) {
                if let Some(account) = replica.routing.codex_accounts.get_mut(&update.account_name)
                {
                    if super::replica::clock_ge(
                        update.updated_at_ms,
                        seq,
                        account.account_updated_at_ms,
                        account.apply_seq,
                    ) {
                        account.status = update.status.clone();
                        account.last_error = update.last_error.clone();
                        account.last_refresh_at_ms = update.last_refresh_at_ms;
                        account.account_id =
                            update.account_id.clone().or(account.account_id.clone());
                        account.account_updated_at_ms = update.updated_at_ms;
                        account.apply_seq = seq;
                        if let Some(expires) =
                            llm_access_core::store::codex_auth_access_token_expires_at_ms(
                                &auth_json,
                            )
                        {
                            account.access_expires_at_ms = Some(expires);
                        }
                    }
                } else {
                    route_missing = true;
                }
                delta.codex_auth.insert(update.account_name.clone(), entry);
            }
            super::replica::merge_delta_tokens(replica, delta);
        });
        self.advance_last_token_seen_ms(update.updated_at_ms);
        if route_missing {
            // Auth refresh can race an account recreate. The token is safe to
            // publish immediately, while the complete routing row (settings,
            // proxy, limits) must be recovered from authoritative storage.
            self.notify_hydrate();
        }
    }

    /// Patch Kiro cached balance/status using the status-cache clock.
    pub fn apply_kiro_status(&self, update: AdminKiroStatusCacheUpdate) {
        let mut account_missing = false;
        self.rcu_with_seq(|replica, seq| {
            if let Some(account) = replica.routing.kiro_accounts.get_mut(&update.account_name) {
                if super::replica::clock_ge(
                    update.refreshed_at_ms,
                    seq,
                    account.status_refreshed_at_ms,
                    account.status_apply_seq,
                ) {
                    account.cached_balance = update.balance;
                    account.cached_cache = Some(update.cache);
                    account.status_refreshed_at_ms = update.refreshed_at_ms;
                    account.status_apply_seq = seq;
                    replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
                }
            } else {
                account_missing = true;
            }
        });
        if account_missing {
            self.notify_hydrate();
        }
    }

    /// Replace the Codex rate-limit snapshot used by limit-aware candidate
    /// ordering immediately after its durable write commits.
    pub fn apply_codex_rate_limit_status(
        &self,
        snapshot: llm_access_core::store::CodexRateLimitStatus,
    ) {
        self.rcu_with_seq(|replica, seq| {
            let incoming_at = snapshot.last_checked_at.unwrap_or(0);
            let current_at = replica
                .routing
                .codex_rate_limit
                .as_ref()
                .and_then(|status| status.last_checked_at)
                .unwrap_or(0);
            if super::replica::clock_ge(
                incoming_at,
                seq,
                current_at,
                replica.routing.codex_rate_limit_apply_seq,
            ) {
                replica.routing.codex_rate_limit = Some(snapshot);
                replica.routing.codex_rate_limit_apply_seq = seq;
                replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
            }
        });
    }

    /// Saturating-add flushed billable tokens for one key.
    pub fn apply_billable_delta(&self, key_id: &str, billable_tokens_delta: i64) {
        if billable_tokens_delta == 0 {
            return;
        }
        let mut key_missing = false;
        self.rcu(|replica| {
            if let Some(key) = replica.routing.keys_by_id.get_mut(key_id) {
                key.billable_tokens_used = key
                    .billable_tokens_used
                    .saturating_add(billable_tokens_delta.max(0));
                replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
            } else {
                key_missing = true;
            }
        });
        if key_missing {
            self.notify_hydrate();
        }
    }

    /// Monotonically merge a key reloaded after its durable write.
    pub fn apply_key_upsert(&self, mut entry: KeyDispatchEntry) {
        self.rcu_with_seq(|replica, seq| {
            entry.apply_seq = seq;
            super::replica::merge_key_upsert(replica, entry);
        });
    }

    /// Apply one key plus its selected account views/tokens in a single RCU.
    pub fn apply_lazy_slice(
        &self,
        key: KeyDispatchEntry,
        mut kiro: Vec<(KiroRoutingEntry, Option<TokenEntry>)>,
        mut codex: Vec<(CodexRoutingEntry, Option<TokenEntry>)>,
    ) {
        // A stale shared-cache payload may predate an account disable. Enforce
        // the same hard boundary at the final in-process publication point.
        kiro.retain(|(entry, _)| {
            entry.status == llm_access_core::store::KEY_STATUS_ACTIVE && !entry.disabled
        });
        codex.retain(|(entry, _)| entry.status == llm_access_core::store::KEY_STATUS_ACTIVE);
        let kiro_tokens = kiro
            .iter()
            .filter(|(_, token)| token.is_some())
            .map(|(entry, _)| entry.account_name.clone())
            .collect::<Vec<_>>();
        let codex_tokens = codex
            .iter()
            .filter(|(_, token)| token.is_some())
            .map(|(entry, _)| entry.account_name.clone())
            .collect::<Vec<_>>();
        self.touch_tokens(llm_access_core::store::PROVIDER_KIRO, &kiro_tokens);
        self.touch_tokens(llm_access_core::store::PROVIDER_CODEX, &codex_tokens);
        self.rcu(|replica| {
            // Lazy data came from Valkey/Postgres, not from a just-committed
            // local mutation. Preserve its durable clocks so an older fill
            // cannot overwrite a newer write-through update or survive a
            // later authoritative hydrate as a synthetic local change.
            super::replica::merge_lazy_slice(replica, key, kiro, codex);
        });
    }

    /// Drop a key and write tombstones.
    pub fn apply_key_delete(&self, key_id: &str, key_hash: &str, deleted_at_ms: i64) {
        self.rcu_with_seq(|replica, seq| {
            super::replica::merge_key_delete(replica, key_id, key_hash, Tombstone {
                deleted_at_ms,
                apply_seq: seq,
            });
        });
    }

    /// Monotonically merge a Kiro account reloaded after its durable write.
    pub fn apply_kiro_account_upsert(
        &self,
        mut entry: KiroRoutingEntry,
        mut token: Option<TokenEntry>,
    ) {
        if entry.status != llm_access_core::store::KEY_STATUS_ACTIVE || entry.disabled {
            self.apply_account_delete(
                llm_access_core::store::PROVIDER_KIRO,
                &entry.account_name,
                entry.account_updated_at_ms,
            );
            return;
        }
        if token.is_some() {
            self.touch_tokens(
                llm_access_core::store::PROVIDER_KIRO,
                std::slice::from_ref(&entry.account_name),
            );
        }
        self.rcu_with_seq(|replica, seq| {
            entry.account_apply_seq = seq;
            if let Some(token) = token.as_mut() {
                token.apply_seq = seq;
            }
            super::replica::merge_kiro_account_upsert(replica, entry, token);
        });
    }

    /// Monotonically merge a Codex account reloaded after its durable write.
    pub fn apply_codex_account_upsert(
        &self,
        mut entry: CodexRoutingEntry,
        mut token: Option<TokenEntry>,
    ) {
        if entry.status != llm_access_core::store::KEY_STATUS_ACTIVE {
            self.apply_account_delete(
                llm_access_core::store::PROVIDER_CODEX,
                &entry.account_name,
                entry.account_updated_at_ms,
            );
            return;
        }
        if token.is_some() {
            self.touch_tokens(
                llm_access_core::store::PROVIDER_CODEX,
                std::slice::from_ref(&entry.account_name),
            );
        }
        self.rcu_with_seq(|replica, seq| {
            entry.apply_seq = seq;
            if let Some(token) = token.as_mut() {
                token.apply_seq = seq;
            }
            super::replica::merge_codex_account_upsert(replica, entry, token);
        });
    }

    /// Drop a Kiro or Codex account and write tombstones.
    pub fn apply_account_delete(&self, provider: &str, account_name: &str, deleted_at_ms: i64) {
        let mut token_removed = false;
        self.rcu_with_seq(|replica, seq| {
            token_removed =
                super::replica::merge_account_delete(replica, provider, account_name, Tombstone {
                    deleted_at_ms,
                    apply_seq: seq,
                });
        });
        if token_removed {
            self.forget_token(provider, account_name);
        }
    }

    /// Monotonically merge an account group and fan out effective membership.
    pub fn apply_group_upsert(
        &self,
        group_id: String,
        account_names: Vec<String>,
        updated_at_ms: i64,
    ) {
        self.rcu_with_seq(|replica, seq| {
            super::replica::merge_group_upsert(replica, group_id, GroupEntry {
                account_names,
                updated_at_ms,
                apply_seq: seq,
            });
        });
    }

    /// Drop a group, tombstone it, and fan-out keys that pointed at it.
    pub fn apply_group_delete(&self, provider: &str, group_id: &str, deleted_at_ms: i64) {
        self.rcu_with_seq(|replica, seq| {
            super::replica::merge_group_delete(replica, provider, group_id, Tombstone {
                deleted_at_ms,
                apply_seq: seq,
            });
        });
    }

    /// Monotonically merge a direct Anthropic channel.
    pub fn apply_anthropic_channel_upsert(&self, mut entry: AnthropicChannelEntry) {
        self.rcu_with_seq(|replica, seq| {
            entry.apply_seq = seq;
            super::replica::merge_anthropic_channel_upsert(replica, entry);
        });
    }

    /// Drop a direct Anthropic channel.
    pub fn apply_anthropic_channel_delete(&self, channel_name: &str, deleted_at_ms: i64) {
        self.rcu_with_seq(|replica, seq| {
            super::replica::merge_anthropic_channel_delete(replica, channel_name, Tombstone {
                deleted_at_ms,
                apply_seq: seq,
            });
        });
    }

    /// Replace runtime config and restamp key policy timeouts / kmodels.
    pub fn apply_runtime_config(&self, runtime: RuntimeConfigRecord) {
        let next_max_bytes = runtime.dispatch_cache_max_bytes.max(0) as u64;
        self.rcu_with_seq(|replica, seq| {
            if super::replica::clock_ge(
                runtime.updated_at_ms,
                seq,
                replica.routing.runtime.updated_at_ms,
                replica.routing.runtime_apply_seq,
            ) {
                stamp_runtime_policy(&mut replica.routing.keys_by_id, &runtime);
                replica.routing.runtime = runtime;
                replica.routing.runtime_apply_seq = seq;
                replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
                if next_max_bytes > 0 {
                    self.max_bytes.store(
                        next_max_bytes.clamp(
                            llm_access_core::store::MIN_DISPATCH_CACHE_MAX_BYTES,
                            llm_access_core::store::MAX_DISPATCH_CACHE_MAX_BYTES,
                        ),
                        std::sync::atomic::Ordering::Release,
                    );
                }
            }
        });
    }

    /// Patch Codex `auth_refresh_enabled` without touching Token Plane.
    pub fn apply_codex_auth_refresh_enabled(
        &self,
        account_name: &str,
        enabled: bool,
        updated_at_ms: i64,
    ) {
        let mut account_missing = false;
        self.rcu_with_seq(|replica, seq| {
            if let Some(account) = replica.routing.codex_accounts.get_mut(account_name) {
                if super::replica::clock_ge(
                    updated_at_ms,
                    seq,
                    account.account_updated_at_ms,
                    account.apply_seq,
                ) {
                    account.auth_refresh_enabled = enabled;
                    account.account_updated_at_ms = updated_at_ms;
                    account.apply_seq = seq;
                    replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
                }
            } else {
                account_missing = true;
            }
        });
        if account_missing {
            self.notify_hydrate();
        }
    }

    /// Admin Codex refresh: clear routing last_error, write last_refresh.
    pub fn apply_codex_admin_refresh(
        &self,
        account_name: &str,
        last_refresh_at_ms: i64,
        updated_at_ms: i64,
    ) {
        let mut account_missing = false;
        self.rcu_with_seq(|replica, seq| {
            if let Some(account) = replica.routing.codex_accounts.get_mut(account_name) {
                if super::replica::clock_ge(
                    updated_at_ms,
                    seq,
                    account.account_updated_at_ms,
                    account.apply_seq,
                ) {
                    account.last_error = None;
                    account.last_refresh_at_ms = Some(last_refresh_at_ms);
                    account.account_updated_at_ms = updated_at_ms;
                    account.apply_seq = seq;
                    replica.routing.routing_epoch = replica.routing.routing_epoch.saturating_add(1);
                }
            } else {
                account_missing = true;
            }
        });
        if account_missing {
            self.notify_hydrate();
        }
    }

    /// Full-scan token plane: merge incoming, drop PG-missing rows without
    /// local seq.
    pub fn apply_token_full_scan(&self, incoming: TokenPlane, preserve_after_seq: u64) {
        let newest = newest_token_ms(&incoming);
        self.rcu(|replica| {
            let incoming_kiro = incoming
                .kiro_auth
                .keys()
                .cloned()
                .collect::<hashbrown::HashSet<_>>();
            let incoming_codex = incoming
                .codex_auth
                .keys()
                .cloned()
                .collect::<hashbrown::HashSet<_>>();
            let token_count_before = replica
                .tokens
                .kiro_auth
                .len()
                .saturating_add(replica.tokens.codex_auth.len());
            super::replica::merge_delta_tokens(replica, incoming);
            replica.tokens.kiro_auth.retain(|name, entry| {
                incoming_kiro.contains(name) || entry.apply_seq > preserve_after_seq
            });
            replica.tokens.codex_auth.retain(|name, entry| {
                incoming_codex.contains(name) || entry.apply_seq > preserve_after_seq
            });
            let token_count_after = replica
                .tokens
                .kiro_auth
                .len()
                .saturating_add(replica.tokens.codex_auth.len());
            if token_count_after < token_count_before {
                replica.tokens.token_epoch = replica.tokens.token_epoch.saturating_add(1);
            }
        });
        self.advance_last_token_seen_ms(newest);
    }

    /// Merge a full hydrate snapshot.
    pub fn apply_hydrate_full(
        &self,
        incoming: super::replica::DispatchReplica,
        hydrate_started_at_ms: i64,
        preserve_after_seq: u64,
    ) {
        self.rcu(|replica| {
            super::replica::merge_hydrate_full(
                replica,
                incoming,
                hydrate_started_at_ms,
                preserve_after_seq,
            );
            let configured_max_bytes =
                replica.routing.runtime.dispatch_cache_max_bytes.max(0) as u64;
            if configured_max_bytes > 0 {
                self.max_bytes.store(
                    configured_max_bytes.clamp(
                        llm_access_core::store::MIN_DISPATCH_CACHE_MAX_BYTES,
                        llm_access_core::store::MAX_DISPATCH_CACHE_MAX_BYTES,
                    ),
                    std::sync::atomic::Ordering::Release,
                );
            }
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

fn kiro_auth_disabled(auth_json: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(auth_json)
        .ok()
        .and_then(|value| value.get("disabled").and_then(serde_json::Value::as_bool))
        .unwrap_or(false)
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
    keys: &mut hashbrown::HashMap<String, KeyDispatchEntry>,
    runtime: &RuntimeConfigRecord,
) {
    for key in keys.values_mut() {
        stamp_key_runtime_policy(&mut key.policy, runtime);
    }
}

pub(crate) fn stamp_key_runtime_policy(policy: &mut KeyRoutePolicy, runtime: &RuntimeConfigRecord) {
    policy.upstream_headers_timeout_ms = runtime.kiro_upstream_headers_timeout_ms.max(0) as u64;
    policy.stream_idle_timeout_ms = runtime.kiro_stream_idle_timeout_ms.max(0) as u64;
    policy.rate_limit_cooldown_seconds = runtime.kiro_rate_limit_cooldown_seconds as u64;
    policy.cache_kmodels_json = runtime.kiro_cache_kmodels_json.clone();
    policy.cache_policy_json = crate::postgres::effective_kiro_cache_policy_json(
        &runtime.kiro_cache_policy_json,
        policy.cache_policy_override_json.as_deref(),
    )
    .unwrap_or_else(|_| runtime.kiro_cache_policy_json.clone());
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
    policy.billable_model_multipliers_json = policy
        .billable_model_multipliers_override_json
        .clone()
        .unwrap_or_else(|| runtime.kiro_billable_model_multipliers_json.clone());
    policy.status_refresh_interval_seconds =
        runtime.kiro_status_refresh_max_interval_seconds.max(0) as u64;
}
