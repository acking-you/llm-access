//! Authoritative full-hydrate merge with an explicit publication watermark.

use hashbrown::{HashMap, HashSet};

use super::{
    merge::{
        apply_incoming_channel, apply_incoming_codex, apply_incoming_group, apply_incoming_key,
        apply_incoming_kiro, clock_ge, merge_delta_tokens, TOMBSTONE_RETENTION_MS,
    },
    *,
};

fn gc_tombstones(
    tombstones: &mut HashMap<TombstoneKey, Tombstone>,
    preserve_after_seq: u64,
    hydrated_at_ms: i64,
) {
    if hydrated_at_ms <= 0 {
        return;
    }
    let oldest_safe_ms = hydrated_at_ms.saturating_sub(TOMBSTONE_RETENTION_MS);
    tombstones.retain(|_, tombstone| {
        tombstone.apply_seq > preserve_after_seq || tombstone.deleted_at_ms >= oldest_safe_ms
    });
}

fn clear_confirmed_tombstone(
    tombstones: &mut HashMap<TombstoneKey, Tombstone>,
    key: TombstoneKey,
    preserve_after_seq: u64,
) {
    if tombstones
        .get(&key)
        .is_some_and(|tombstone| tombstone.apply_seq <= preserve_after_seq)
    {
        tombstones.remove(&key);
    }
}

/// Local sequences at or before the hydrate watermark describe mutations the
/// authoritative query must already include. Demote them before comparing
/// equal-millisecond rows, otherwise a local sequence would incorrectly beat
/// the final durable payload merely because Postgres rows carry sequence zero.
fn demote_confirmed_apply_sequences(current: &mut DispatchReplica, preserve_after_seq: u64) {
    for key in current.routing.keys_by_id.values_mut() {
        if key.apply_seq <= preserve_after_seq {
            key.apply_seq = 0;
        }
    }
    for account in current.routing.kiro_accounts.values_mut() {
        if account.account_apply_seq <= preserve_after_seq {
            account.account_apply_seq = 0;
        }
        if account.status_apply_seq <= preserve_after_seq {
            account.status_apply_seq = 0;
        }
    }
    for account in current.routing.codex_accounts.values_mut() {
        if account.apply_seq <= preserve_after_seq {
            account.apply_seq = 0;
        }
    }
    for group in current.routing.groups_by_id.values_mut() {
        if group.apply_seq <= preserve_after_seq {
            group.apply_seq = 0;
        }
    }
    for channel in current.routing.anthropic_channels.values_mut() {
        if channel.apply_seq <= preserve_after_seq {
            channel.apply_seq = 0;
        }
    }
    for token in current
        .tokens
        .kiro_auth
        .values_mut()
        .chain(current.tokens.codex_auth.values_mut())
    {
        if token.apply_seq <= preserve_after_seq {
            token.apply_seq = 0;
        }
    }
    if current.routing.runtime_apply_seq <= preserve_after_seq {
        current.routing.runtime_apply_seq = 0;
    }
}

/// Full-hydrate merge. The durable snapshot replaces old state while local
/// mutations committed after `preserve_after_seq` survive the async load.
///
/// ```text
/// capture seq N -> await Postgres -> lock writer -> merge snapshot
///                                      `-> preserve local seq > N only
/// ```
pub(in crate::local_dispatch_cache) fn merge_hydrate_full(
    current: &mut DispatchReplica,
    incoming: DispatchReplica,
    hydrate_started_at_ms: i64,
    preserve_after_seq: u64,
) {
    demote_confirmed_apply_sequences(current, preserve_after_seq);
    // The Postgres snapshot is authoritative over mutations already committed
    // at its watermark. Only tombstones published while the async load was in
    // flight may reject rows in this snapshot. Older tombstones are retained
    // separately for stale Valkey lazy fills.
    let concurrent_tombstones = current
        .routing
        .tombstones
        .iter()
        .filter(|(_, tombstone)| tombstone.apply_seq > preserve_after_seq)
        .map(|(key, tombstone)| (key.clone(), *tombstone))
        .collect::<HashMap<_, _>>();
    let incoming_keys = incoming
        .routing
        .keys_by_id
        .values()
        .map(|key| (key.key_id.clone(), key.key_hash.clone()))
        .collect::<HashMap<_, _>>();
    for (_, key) in incoming.routing.keys_by_id {
        apply_incoming_key(
            &mut current.routing.keys_by_id,
            &mut current.routing.keys_by_hash,
            &concurrent_tombstones,
            key,
        );
    }
    current
        .routing
        .keys_by_id
        .retain(|id, entry| incoming_keys.contains_key(id) || entry.apply_seq > preserve_after_seq);
    current
        .routing
        .keys_by_hash
        .retain(|_, id| current.routing.keys_by_id.contains_key(id));

    let incoming_kiro: HashSet<String> = incoming.routing.kiro_accounts.keys().cloned().collect();
    for (_, account) in incoming.routing.kiro_accounts {
        apply_incoming_kiro(&mut current.routing.kiro_accounts, &concurrent_tombstones, account);
    }
    current.routing.kiro_accounts.retain(|name, entry| {
        incoming_kiro.contains(name) || entry.apply_seq() > preserve_after_seq
    });

    let incoming_codex: HashSet<String> = incoming.routing.codex_accounts.keys().cloned().collect();
    for (_, account) in incoming.routing.codex_accounts {
        apply_incoming_codex(&mut current.routing.codex_accounts, &concurrent_tombstones, account);
    }
    current.routing.codex_accounts.retain(|name, entry| {
        incoming_codex.contains(name) || entry.apply_seq > preserve_after_seq
    });

    let incoming_groups: HashSet<String> = incoming.routing.groups_by_id.keys().cloned().collect();
    for (id, group) in incoming.routing.groups_by_id {
        apply_incoming_group(&mut current.routing.groups_by_id, &concurrent_tombstones, id, group);
    }
    current
        .routing
        .groups_by_id
        .retain(|id, entry| incoming_groups.contains(id) || entry.apply_seq > preserve_after_seq);

    let incoming_channels: HashSet<String> = incoming
        .routing
        .anthropic_channels
        .keys()
        .cloned()
        .collect();
    for (_, channel) in incoming.routing.anthropic_channels {
        apply_incoming_channel(
            &mut current.routing.anthropic_channels,
            &concurrent_tombstones,
            channel,
        );
    }
    current.routing.anthropic_channels.retain(|name, entry| {
        incoming_channels.contains(name) || entry.apply_seq > preserve_after_seq
    });

    if clock_ge(
        incoming.routing.runtime.updated_at_ms,
        incoming.routing.runtime_apply_seq,
        current.routing.runtime.updated_at_ms,
        current.routing.runtime_apply_seq,
    ) {
        current.routing.runtime = incoming.routing.runtime;
        current.routing.runtime_apply_seq = incoming.routing.runtime_apply_seq;
    }
    if current.routing.codex_rate_limit_apply_seq <= preserve_after_seq {
        current.routing.codex_rate_limit = incoming.routing.codex_rate_limit;
        current.routing.codex_rate_limit_apply_seq = incoming.routing.codex_rate_limit_apply_seq;
    }

    let incoming_kiro_tokens = incoming
        .tokens
        .kiro_auth
        .keys()
        .cloned()
        .collect::<HashSet<_>>();
    let incoming_codex_tokens = incoming
        .tokens
        .codex_auth
        .keys()
        .cloned()
        .collect::<HashSet<_>>();

    // A row present in the authoritative snapshot confirms that every older
    // local delete for that identity has been superseded. Keep only deletes
    // committed after the watermark; those may not be visible to the query.
    for (key_id, key_hash) in &incoming_keys {
        clear_confirmed_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::KeyId(key_id.clone()),
            preserve_after_seq,
        );
        clear_confirmed_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::KeyHash(key_hash.clone()),
            preserve_after_seq,
        );
    }
    for name in &incoming_kiro {
        clear_confirmed_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::KiroAccount(name.clone()),
            preserve_after_seq,
        );
    }
    for name in &incoming_codex {
        clear_confirmed_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::CodexAccount(name.clone()),
            preserve_after_seq,
        );
    }
    for group_id in &incoming_groups {
        clear_confirmed_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::Group(group_id.clone()),
            preserve_after_seq,
        );
    }
    for channel_name in &incoming_channels {
        clear_confirmed_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::Channel(channel_name.clone()),
            preserve_after_seq,
        );
    }
    for name in &incoming_kiro_tokens {
        clear_confirmed_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::KiroAuth(name.clone()),
            preserve_after_seq,
        );
    }
    for name in &incoming_codex_tokens {
        clear_confirmed_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::CodexAuth(name.clone()),
            preserve_after_seq,
        );
    }

    gc_tombstones(
        &mut current.routing.tombstones,
        preserve_after_seq,
        incoming.routing.hydrated_at_ms,
    );
    current.routing.hydrated_at_ms = incoming
        .routing
        .hydrated_at_ms
        .max(current.routing.hydrated_at_ms);
    current.routing.last_hydrate_started_at_ms = hydrate_started_at_ms;
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);

    let token_count_before = current
        .tokens
        .kiro_auth
        .len()
        .saturating_add(current.tokens.codex_auth.len());
    let retained_tombstones =
        std::mem::replace(&mut current.routing.tombstones, concurrent_tombstones);
    merge_delta_tokens(current, incoming.tokens);
    current.routing.tombstones = retained_tombstones;
    current.tokens.kiro_auth.retain(|name, entry| {
        incoming_kiro_tokens.contains(name) || entry.apply_seq > preserve_after_seq
    });
    current.tokens.codex_auth.retain(|name, entry| {
        incoming_codex_tokens.contains(name) || entry.apply_seq > preserve_after_seq
    });
    let token_count_after = current
        .tokens
        .kiro_auth
        .len()
        .saturating_add(current.tokens.codex_auth.len());
    if token_count_after < token_count_before {
        current.tokens.token_epoch = current.tokens.token_epoch.saturating_add(1);
    }
}
