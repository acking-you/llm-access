//! Token-only LRU eviction and replica memory estimation.

use std::sync::{atomic::Ordering, Arc};

use lru::LruCache;

use super::{
    unix_ms, AnthropicChannelEntry, CodexRoutingEntry, DispatchMemoryBreakdown, DispatchReplica,
    GroupEntry, KeyDispatchEntry, KeyRoutePolicy, KiroRoutingEntry, LocalDispatchCache, TokenEntry,
    TokenPlane, Tombstone, TombstoneKey,
};

pub(super) struct TokenAccessTracker {
    recency: LruCache<String, ()>,
}

impl Default for TokenAccessTracker {
    fn default() -> Self {
        Self {
            // The byte budget, not an entry count, is authoritative. This
            // index is therefore unbounded and entries are removed alongside
            // token eviction/deletion.
            recency: LruCache::unbounded(),
        }
    }
}

impl TokenAccessTracker {
    fn key(provider: &str, account_name: &str) -> String {
        format!("{provider}:{account_name}")
    }

    fn touch(&mut self, provider: &str, account_names: &[String]) {
        for account_name in account_names {
            self.recency.put(Self::key(provider, account_name), ());
        }
    }

    fn contains(&self, provider: &str, account_name: &str) -> bool {
        self.recency.contains(&Self::key(provider, account_name))
    }

    fn remove(&mut self, provider: &str, account_name: &str) {
        self.recency.pop(&Self::key(provider, account_name));
    }

    fn pop_lru(&mut self) -> Option<String> {
        self.recency.pop_lru().map(|(key, ())| key)
    }

    fn prune_stale(&mut self, tokens: &TokenPlane) {
        let mut previous = std::mem::replace(&mut self.recency, LruCache::unbounded());
        while let Some((key, ())) = previous.pop_lru() {
            let present = key.split_once(':').is_some_and(|(provider, account_name)| {
                if provider == "kiro" {
                    tokens.kiro_auth.contains_key(account_name)
                } else if provider == "codex" {
                    tokens.codex_auth.contains_key(account_name)
                } else {
                    false
                }
            });
            if present {
                // Reinsert oldest to newest so the original ordering survives.
                self.recency.put(key, ());
            }
        }
    }
}
impl LocalDispatchCache {
    pub(super) fn evict_until_under_cap(&self, reason: &str) {
        let _write = self.write_lock.lock();
        let current = self.replica.load_full();
        let mut next = (*current).clone();
        let evicted = self.evict_replica_to_cap(&mut next);
        if !evicted.is_empty() {
            self.replica.store(Arc::new(next));
        }
        self.note_evictions(evicted, reason);
    }

    pub(super) fn evict_replica_to_cap(&self, replica: &mut DispatchReplica) -> Vec<&'static str> {
        let mut access = self.token_access.lock();
        // Full hydrates and scans can remove tokens without going through a
        // point delete. Keep the auxiliary LRU bounded to live token names.
        access.prune_stale(&replica.tokens);
        let cap = self.max_bytes.load(Ordering::Acquire);
        let estimated = estimate_memory(replica).total_bytes();
        if estimated <= cap {
            return Vec::new();
        }
        let evicted = evict_cold_tokens(replica, &mut access, estimated - cap);
        if !evicted.is_empty() {
            replica.tokens.token_epoch = replica.tokens.token_epoch.saturating_add(1);
        }
        evicted
    }

    pub(super) fn note_evictions(&self, evicted: Vec<&'static str>, reason: &str) {
        let Some(last_kind) = evicted.last() else {
            return;
        };
        self.evictions
            .fetch_add(evicted.len() as u64, Ordering::Relaxed);
        self.last_eviction_reason
            .store(Arc::new(Some(reason.to_string())));
        self.last_evicted_kind
            .store(Arc::new(Some((*last_kind).to_string())));
        self.last_eviction_at_ms.store(unix_ms(), Ordering::Relaxed);
    }

    pub(crate) fn touch_tokens(&self, provider: &str, account_names: &[String]) {
        if account_names.is_empty() {
            return;
        }
        self.token_access.lock().touch(provider, account_names);
    }

    pub(crate) fn forget_token(&self, provider: &str, account_name: &str) {
        self.token_access.lock().remove(provider, account_name);
    }
}

#[derive(Clone, Copy)]
enum TokenKind {
    Kiro,
    Codex,
}

fn evict_cold_tokens(
    replica: &mut DispatchReplica,
    access: &mut TokenAccessTracker,
    bytes_to_reclaim: u64,
) -> Vec<&'static str> {
    // Never-touched tokens are colder than every tracked token. Remove those
    // first, then consume the existing `lru` crate's exact recency order.
    let mut never_touched = Vec::new();
    for (name, entry) in &replica.tokens.kiro_auth {
        if !access.contains("kiro", name) {
            never_touched.push((TokenKind::Kiro, name.clone(), token_estimated_bytes(name, entry)));
        }
    }
    for (name, entry) in &replica.tokens.codex_auth {
        if !access.contains("codex", name) {
            never_touched.push((
                TokenKind::Codex,
                name.clone(),
                token_estimated_bytes(name, entry),
            ));
        }
    }
    let mut reclaimed = 0u64;
    let mut evicted = Vec::new();
    for (kind, name, bytes) in never_touched {
        if reclaimed >= bytes_to_reclaim {
            break;
        }
        let (provider, label) = remove_token(replica, kind, &name);
        access.remove(provider, &name);
        reclaimed = reclaimed.saturating_add(bytes);
        evicted.push(label);
    }
    while reclaimed < bytes_to_reclaim {
        let Some(key) = access.pop_lru() else {
            break;
        };
        let Some((provider, name)) = key.split_once(':') else {
            continue;
        };
        let (kind, bytes) = match provider {
            "kiro" => replica
                .tokens
                .kiro_auth
                .get(name)
                .map(|entry| (TokenKind::Kiro, token_estimated_bytes(name, entry))),
            "codex" => replica
                .tokens
                .codex_auth
                .get(name)
                .map(|entry| (TokenKind::Codex, token_estimated_bytes(name, entry))),
            _ => None,
        }
        .unwrap_or((TokenKind::Kiro, 0));
        if bytes == 0 {
            continue;
        }
        let (_, label) = remove_token(replica, kind, name);
        reclaimed = reclaimed.saturating_add(bytes);
        evicted.push(label);
    }
    evicted
}

fn remove_token(
    replica: &mut DispatchReplica,
    kind: TokenKind,
    name: &str,
) -> (&'static str, &'static str) {
    match kind {
        TokenKind::Kiro => {
            replica.tokens.kiro_auth.remove(name);
            ("kiro", "kiro_token")
        },
        TokenKind::Codex => {
            replica.tokens.codex_auth.remove(name);
            ("codex", "codex_token")
        },
    }
}

pub(super) fn estimate_memory(replica: &DispatchReplica) -> DispatchMemoryBreakdown {
    // This is an allocation estimate, not serialized payload length. Count
    // container slots plus owned heap capacities so a large policy JSON or
    // status error cannot hide behind a fixed per-row constant.
    let token_bytes = replica
        .tokens
        .kiro_auth
        .iter()
        .chain(replica.tokens.codex_auth.iter())
        .map(|(name, entry)| {
            std::mem::size_of::<(String, TokenEntry)>() + name.capacity() + entry.auth_json.len()
        })
        .sum::<usize>();
    let key_bytes = replica
        .routing
        .keys_by_id
        .iter()
        .map(|(map_key, key)| {
            std::mem::size_of::<(String, KeyDispatchEntry)>()
                + map_key.capacity()
                + key_dynamic_bytes(key)
        })
        .sum::<usize>();
    let hash_index_bytes = replica
        .routing
        .keys_by_hash
        .iter()
        .map(|(hash, key_id)| {
            std::mem::size_of::<(String, String)>() + hash.capacity() + key_id.capacity()
        })
        .sum::<usize>();
    let kiro_bytes = replica
        .routing
        .kiro_accounts
        .iter()
        .map(|(map_key, account)| {
            std::mem::size_of::<(String, KiroRoutingEntry)>()
                + map_key.capacity()
                + account.account_name.capacity()
                + option_string_bytes(&account.profile_arn)
                + option_string_bytes(&account.user_id)
                + account.status.capacity()
                + option_string_bytes(&account.last_error)
                + option_string_bytes(&account.routing_error)
                + account.pool_strategy.capacity()
                + account.api_region.capacity()
                + proxy_dynamic_bytes(account.proxy.as_ref())
                + account.routing_identity.capacity()
                + account.cached_balance.as_ref().map_or(0, |balance| {
                    option_string_bytes(&balance.subscription_title)
                        + option_string_bytes(&balance.user_id)
                })
                + account.cached_cache.as_ref().map_or(0, |cache| {
                    cache.status.capacity() + option_string_bytes(&cache.error_message)
                })
        })
        .sum::<usize>();
    let codex_bytes = replica
        .routing
        .codex_accounts
        .iter()
        .map(|(map_key, account)| {
            std::mem::size_of::<(String, CodexRoutingEntry)>()
                + map_key.capacity()
                + account.account_name.capacity()
                + account.installation_id.capacity()
                + option_string_bytes(&account.account_id)
                + account.status.capacity()
                + option_string_bytes(&account.route_weight_tier)
                + option_string_bytes(&account.last_error)
                + option_string_bytes(&account.routing_error)
                + proxy_dynamic_bytes(account.proxy.as_ref())
        })
        .sum::<usize>();
    let group_bytes = replica
        .routing
        .groups_by_id
        .iter()
        .map(|(group_id, group)| {
            std::mem::size_of::<(String, GroupEntry)>()
                + group_id.capacity()
                + group
                    .account_names
                    .capacity()
                    .saturating_mul(std::mem::size_of::<String>())
                + group
                    .account_names
                    .iter()
                    .map(String::capacity)
                    .sum::<usize>()
        })
        .sum::<usize>();
    let channel_bytes = replica
        .routing
        .anthropic_channels
        .iter()
        .map(|(map_key, channel)| {
            std::mem::size_of::<(String, AnthropicChannelEntry)>()
                + map_key.capacity()
                + channel.channel_name.capacity()
                + channel.status.capacity()
                + channel.base_url.capacity()
                + option_string_bytes(&channel.api_key)
                + option_string_bytes(&channel.routing_error)
                + channel
                    .cache_hit_rate_limits
                    .capacity()
                    .saturating_mul(std::mem::size_of::<
                        llm_access_core::store::AnthropicCacheHitRateLimit,
                    >())
                + proxy_dynamic_bytes(channel.proxy.as_ref())
        })
        .sum::<usize>();
    let tombstone_bytes = replica
        .routing
        .tombstones
        .keys()
        .map(|key| std::mem::size_of::<(TombstoneKey, Tombstone)>() + tombstone_dynamic_bytes(key))
        .sum::<usize>();

    DispatchMemoryBreakdown {
        base_bytes: std::mem::size_of::<DispatchReplica>() as u64,
        token_bytes: token_bytes as u64,
        key_bytes: key_bytes as u64,
        key_hash_index_bytes: hash_index_bytes as u64,
        kiro_account_bytes: kiro_bytes as u64,
        codex_account_bytes: codex_bytes as u64,
        group_bytes: group_bytes as u64,
        anthropic_channel_bytes: channel_bytes as u64,
        tombstone_bytes: tombstone_bytes as u64,
        runtime_bytes: runtime_dynamic_bytes(&replica.routing.runtime) as u64,
        codex_rate_limit_bytes: codex_status_dynamic_bytes(
            replica.routing.codex_rate_limit.as_ref(),
        ) as u64,
    }
}

fn key_dynamic_bytes(key: &KeyDispatchEntry) -> usize {
    key.key_id.capacity()
        + key.key_hash.capacity()
        + key.key_name.capacity()
        + key.provider_type.capacity()
        + key.protocol_family.capacity()
        + key.status.capacity()
        + key.route_strategy.capacity()
        + option_string_bytes(&key.account_group_id)
        + key
            .selected_account_names
            .capacity()
            .saturating_mul(std::mem::size_of::<String>())
        + key
            .selected_account_names
            .iter()
            .map(String::capacity)
            .sum::<usize>()
        + policy_dynamic_bytes(&key.policy)
}

fn policy_dynamic_bytes(policy: &KeyRoutePolicy) -> usize {
    let preferred_accounts = policy
        .model_group_preferred_account_names
        .iter()
        .map(|(model, accounts)| {
            64 + model.capacity()
                + accounts
                    .capacity()
                    .saturating_mul(std::mem::size_of::<String>())
                + accounts.iter().map(String::capacity).sum::<usize>()
        })
        .sum::<usize>();
    let channel_preferences = policy
        .model_channel_preferences
        .iter()
        .map(|(model, channel)| 64 + model.capacity() + channel.capacity())
        .sum::<usize>();
    let preference_group_ids = policy
        .model_group_preference_group_ids
        .iter()
        .map(|(model, group_id)| 64 + model.capacity() + group_id.capacity())
        .sum::<usize>();
    policy.policy_fallback_model.capacity()
        + policy.model_name_map_json.capacity()
        + preferred_accounts
        + preference_group_ids
        + policy.cache_kmodels_json.capacity()
        + policy.cache_policy_json.capacity()
        + option_string_bytes(&policy.cache_policy_override_json)
        + policy.prefix_cache_mode.capacity()
        + policy.billable_model_multipliers_json.capacity()
        + option_string_bytes(&policy.billable_model_multipliers_override_json)
        + policy.preferred_pool_strategy.capacity()
        + policy.anthropic_upstream_pool_mode.capacity()
        + channel_preferences
}

fn runtime_dynamic_bytes(runtime: &crate::records::RuntimeConfigRecord) -> usize {
    runtime.id.capacity()
        + runtime.codex_client_version.capacity()
        + runtime.usage_query_bind_addr.capacity()
        + runtime.usage_query_base_url.capacity()
        + runtime.kiro_cache_kmodels_json.capacity()
        + runtime.kiro_billable_model_multipliers_json.capacity()
        + runtime.kiro_cache_policy_json.capacity()
        + runtime.kiro_prefix_cache_mode.capacity()
        + option_string_bytes(&runtime.kiro_thinking_guard_codex_key_id)
        + runtime.kiro_thinking_guard_keywords_json.capacity()
        + runtime.kiro_thinking_guard_identity_response_zh.capacity()
        + runtime.kiro_thinking_guard_identity_response_en.capacity()
        + runtime.kiro_thinking_guard_refusal_response_zh.capacity()
        + runtime.kiro_thinking_guard_refusal_response_en.capacity()
}

fn proxy_dynamic_bytes(proxy: Option<&llm_access_core::store::ProviderProxyConfig>) -> usize {
    proxy.map_or(0, |proxy| {
        proxy.proxy_url.capacity()
            + option_string_bytes(&proxy.proxy_username)
            + option_string_bytes(&proxy.proxy_password)
    })
}

fn codex_status_dynamic_bytes(
    status: Option<&llm_access_core::store::CodexRateLimitStatus>,
) -> usize {
    status.map_or(0, |status| {
        status.status.capacity()
            + status.source_url.capacity()
            + option_string_bytes(&status.error_message)
            + status
                .accounts
                .capacity()
                .saturating_mul(
                    std::mem::size_of::<llm_access_core::store::CodexPublicAccountStatus>(),
                )
            + status
                .accounts
                .iter()
                .map(|account| {
                    account.name.capacity()
                        + account.status.capacity()
                        + option_string_bytes(&account.plan_type)
                        + option_string_bytes(&account.usage_error_message)
                })
                .sum::<usize>()
            + status
                .buckets
                .capacity()
                .saturating_mul(std::mem::size_of::<llm_access_core::store::CodexRateLimitBucket>())
            + status
                .buckets
                .iter()
                .map(|bucket| {
                    bucket.limit_id.capacity()
                        + option_string_bytes(&bucket.limit_name)
                        + bucket.display_name.capacity()
                        + option_string_bytes(&bucket.plan_type)
                        + option_string_bytes(&bucket.account_name)
                        + bucket
                            .credits
                            .as_ref()
                            .map_or(0, |credits| option_string_bytes(&credits.balance))
                })
                .sum::<usize>()
    })
}

fn tombstone_dynamic_bytes(key: &TombstoneKey) -> usize {
    match key {
        TombstoneKey::KeyId(value)
        | TombstoneKey::KeyHash(value)
        | TombstoneKey::KiroAccount(value)
        | TombstoneKey::CodexAccount(value)
        | TombstoneKey::Group(value)
        | TombstoneKey::Channel(value)
        | TombstoneKey::KiroAuth(value)
        | TombstoneKey::CodexAuth(value) => value.capacity(),
    }
}

fn option_string_bytes(value: &Option<String>) -> usize {
    value.as_ref().map_or(0, String::capacity)
}

fn token_estimated_bytes(name: &str, entry: &TokenEntry) -> u64 {
    std::mem::size_of::<(String, TokenEntry)>()
        .saturating_add(name.len())
        .saturating_add(entry.auth_json.len()) as u64
}
