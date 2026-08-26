//! Point, lazy-fill, and write-through replica mutations.

use llm_access_core::store::{PROVIDER_CODEX, PROVIDER_KIRO};

use super::{
    merge::{
        apply_incoming_channel, apply_incoming_codex, apply_incoming_group, apply_incoming_key,
        apply_incoming_kiro, clock_ge, insert_tombstone, merge_delta_tokens,
    },
    routing::refresh_all_model_group_preferences,
    *,
};

pub(in crate::local_dispatch_cache) fn merge_lazy_slice(
    current: &mut DispatchReplica,
    key: KeyDispatchEntry,
    kiro: Vec<(KiroRoutingEntry, Option<TokenEntry>)>,
    codex: Vec<(CodexRoutingEntry, Option<TokenEntry>)>,
) {
    let key_id = key.key_id.clone();
    let provider = key.provider_type.clone();
    apply_incoming_key(
        &mut current.routing.keys_by_id,
        &mut current.routing.keys_by_hash,
        &current.routing.tombstones,
        key,
    );
    let mut tokens = TokenPlane::default();
    for (entry, token) in kiro {
        let name = entry.account_name.clone();
        apply_incoming_kiro(&mut current.routing.kiro_accounts, &current.routing.tombstones, entry);
        if let Some(token) = token {
            tokens.kiro_auth.insert(name, token);
        }
    }
    for (entry, token) in codex {
        let name = entry.account_name.clone();
        apply_incoming_codex(
            &mut current.routing.codex_accounts,
            &current.routing.tombstones,
            entry,
        );
        if let Some(token) = token {
            tokens.codex_auth.insert(name, token);
        }
    }
    merge_delta_tokens(current, tokens);
    // Stale Valkey slices and authoritative Postgres slices use this same
    // publication boundary. Resolve membership against the final monotonic
    // maps, not merely the incoming slice: a stale disabled row must not hide
    // a newer active write-through account, while a genuinely disabled row
    // must not make every later resolve look incomplete and refill again.
    let available = if provider == PROVIDER_KIRO {
        current
            .routing
            .kiro_accounts
            .iter()
            .filter(|(_, entry)| {
                entry.status == llm_access_core::store::KEY_STATUS_ACTIVE && !entry.disabled
            })
            .map(|(name, _)| name.clone())
            .collect::<hashbrown::HashSet<_>>()
    } else if provider == PROVIDER_CODEX {
        current
            .routing
            .codex_accounts
            .iter()
            .filter(|(_, entry)| entry.status == llm_access_core::store::KEY_STATUS_ACTIVE)
            .map(|(name, _)| name.clone())
            .collect::<hashbrown::HashSet<_>>()
    } else {
        hashbrown::HashSet::new()
    };
    if let Some(key) = current.routing.keys_by_id.get_mut(&key_id) {
        key.selected_account_names
            .retain(|name| available.contains(name));
    }
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Monotonically merge one locally reloaded key row.
pub(in crate::local_dispatch_cache) fn merge_key_upsert(
    current: &mut DispatchReplica,
    key: KeyDispatchEntry,
) {
    apply_incoming_key(
        &mut current.routing.keys_by_id,
        &mut current.routing.keys_by_hash,
        &current.routing.tombstones,
        key,
    );
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Apply a key deletion only when its clock is not older than a concurrently
/// recreated row.
pub(in crate::local_dispatch_cache) fn merge_key_delete(
    current: &mut DispatchReplica,
    key_id: &str,
    key_hash: &str,
    tombstone: Tombstone,
) {
    let delete_wins = current.routing.keys_by_id.get(key_id).is_none_or(|entry| {
        clock_ge(
            tombstone.deleted_at_ms,
            tombstone.apply_seq,
            entry.key_updated_at_ms,
            entry.apply_seq,
        )
    });
    if delete_wins {
        if let Some(entry) = current.routing.keys_by_id.remove(key_id) {
            if current
                .routing
                .keys_by_hash
                .get(&entry.key_hash)
                .is_some_and(|mapped_id| mapped_id == key_id)
            {
                current.routing.keys_by_hash.remove(&entry.key_hash);
            }
        }
        if current
            .routing
            .keys_by_hash
            .get(key_hash)
            .is_some_and(|mapped_id| mapped_id == key_id)
        {
            current.routing.keys_by_hash.remove(key_hash);
        }
    }
    insert_tombstone(
        &mut current.routing.tombstones,
        TombstoneKey::KeyId(key_id.to_string()),
        tombstone,
    );
    insert_tombstone(
        &mut current.routing.tombstones,
        TombstoneKey::KeyHash(key_hash.to_string()),
        tombstone,
    );
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Monotonically merge one account-group row and fan its effective membership
/// out to keys that reference it.
pub(in crate::local_dispatch_cache) fn merge_group_upsert(
    current: &mut DispatchReplica,
    id: String,
    group: GroupEntry,
) {
    apply_incoming_group(
        &mut current.routing.groups_by_id,
        &current.routing.tombstones,
        id.clone(),
        group,
    );
    if let Some(effective) = current.routing.groups_by_id.get(&id) {
        for key in current.routing.keys_by_id.values_mut() {
            if key.account_group_id.as_deref() == Some(id.as_str()) {
                key.selected_account_names = effective.account_names.clone();
            }
        }
    }
    refresh_all_model_group_preferences(&mut current.routing);
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Monotonically merge one direct Anthropic channel row.
pub(in crate::local_dispatch_cache) fn merge_anthropic_channel_upsert(
    current: &mut DispatchReplica,
    channel: AnthropicChannelEntry,
) {
    apply_incoming_channel(
        &mut current.routing.anthropic_channels,
        &current.routing.tombstones,
        channel,
    );
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Apply a group deletion only when it is not older than a recreated row.
pub(in crate::local_dispatch_cache) fn merge_group_delete(
    current: &mut DispatchReplica,
    provider: &str,
    group_id: &str,
    tombstone: Tombstone,
) {
    let delete_wins = current
        .routing
        .groups_by_id
        .get(group_id)
        .is_none_or(|entry| {
            clock_ge(
                tombstone.deleted_at_ms,
                tombstone.apply_seq,
                entry.updated_at_ms,
                entry.apply_seq,
            )
        });
    if delete_wins {
        current.routing.groups_by_id.remove(group_id);
        for key in current.routing.keys_by_id.values_mut() {
            if key.account_group_id.as_deref() == Some(group_id) {
                key.account_group_id = None;
                if key.route_strategy != "fixed" {
                    key.uses_default_account_pool = true;
                } else {
                    key.selected_account_names.clear();
                }
            }
        }
        fanout_selected_account_names(&mut current.routing, provider);
    }
    insert_tombstone(
        &mut current.routing.tombstones,
        TombstoneKey::Group(group_id.to_string()),
        tombstone,
    );
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Apply a channel deletion only when it is not older than a recreated row.
pub(in crate::local_dispatch_cache) fn merge_anthropic_channel_delete(
    current: &mut DispatchReplica,
    channel_name: &str,
    tombstone: Tombstone,
) {
    let delete_wins = current
        .routing
        .anthropic_channels
        .get(channel_name)
        .is_none_or(|entry| {
            clock_ge(
                tombstone.deleted_at_ms,
                tombstone.apply_seq,
                entry.updated_at_ms,
                entry.apply_seq,
            )
        });
    if delete_wins {
        current.routing.anthropic_channels.remove(channel_name);
    }
    insert_tombstone(
        &mut current.routing.tombstones,
        TombstoneKey::Channel(channel_name.to_string()),
        tombstone,
    );
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Monotonically merge one locally reloaded Kiro account and optional token.
pub(in crate::local_dispatch_cache) fn merge_kiro_account_upsert(
    current: &mut DispatchReplica,
    entry: KiroRoutingEntry,
    token: Option<TokenEntry>,
) {
    let name = entry.account_name.clone();
    apply_incoming_kiro(&mut current.routing.kiro_accounts, &current.routing.tombstones, entry);
    let mut tokens = TokenPlane::default();
    if let Some(token) = token {
        tokens.kiro_auth.insert(name, token);
    }
    merge_delta_tokens(current, tokens);
    fanout_selected_account_names(&mut current.routing, PROVIDER_KIRO);
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Monotonically merge one locally reloaded Codex account and optional token.
pub(in crate::local_dispatch_cache) fn merge_codex_account_upsert(
    current: &mut DispatchReplica,
    entry: CodexRoutingEntry,
    token: Option<TokenEntry>,
) {
    let name = entry.account_name.clone();
    apply_incoming_codex(&mut current.routing.codex_accounts, &current.routing.tombstones, entry);
    let mut tokens = TokenPlane::default();
    if let Some(token) = token {
        tokens.codex_auth.insert(name, token);
    }
    merge_delta_tokens(current, tokens);
    fanout_selected_account_names(&mut current.routing, PROVIDER_CODEX);
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Apply an account deletion independently to routing and token clocks. This
/// prevents a delayed delete callback from removing a concurrently recreated
/// account while still retaining the historical tombstone for stale fills.
pub(in crate::local_dispatch_cache) fn merge_account_delete(
    current: &mut DispatchReplica,
    provider: &str,
    account_name: &str,
    tombstone: Tombstone,
) -> bool {
    let (route_removed, token_removed) = if provider_is_kiro(provider) {
        let route_delete_wins =
            current
                .routing
                .kiro_accounts
                .get(account_name)
                .is_none_or(|entry| {
                    clock_ge(
                        tombstone.deleted_at_ms,
                        tombstone.apply_seq,
                        entry.account_updated_at_ms,
                        entry.account_apply_seq,
                    )
                });
        let token_delete_wins = current
            .tokens
            .kiro_auth
            .get(account_name)
            .is_none_or(|entry| {
                clock_ge(
                    tombstone.deleted_at_ms,
                    tombstone.apply_seq,
                    entry.updated_at_ms,
                    entry.apply_seq,
                )
            });
        if route_delete_wins {
            current.routing.kiro_accounts.remove(account_name);
        }
        if token_delete_wins {
            current.tokens.kiro_auth.remove(account_name);
        }
        insert_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::KiroAccount(account_name.to_string()),
            tombstone,
        );
        insert_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::KiroAuth(account_name.to_string()),
            tombstone,
        );
        (route_delete_wins, token_delete_wins)
    } else if provider_is_codex(provider) {
        let route_delete_wins =
            current
                .routing
                .codex_accounts
                .get(account_name)
                .is_none_or(|entry| {
                    clock_ge(
                        tombstone.deleted_at_ms,
                        tombstone.apply_seq,
                        entry.account_updated_at_ms,
                        entry.apply_seq,
                    )
                });
        let token_delete_wins = current
            .tokens
            .codex_auth
            .get(account_name)
            .is_none_or(|entry| {
                clock_ge(
                    tombstone.deleted_at_ms,
                    tombstone.apply_seq,
                    entry.updated_at_ms,
                    entry.apply_seq,
                )
            });
        if route_delete_wins {
            current.routing.codex_accounts.remove(account_name);
        }
        if token_delete_wins {
            current.tokens.codex_auth.remove(account_name);
        }
        insert_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::CodexAccount(account_name.to_string()),
            tombstone,
        );
        insert_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::CodexAuth(account_name.to_string()),
            tombstone,
        );
        (route_delete_wins, token_delete_wins)
    } else {
        (false, false)
    };
    if route_removed {
        drop_account_from_selected_names(&mut current.routing, provider, account_name);
    }
    if token_removed {
        current.tokens.token_epoch = current.tokens.token_epoch.saturating_add(1);
    }
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
    token_removed
}
