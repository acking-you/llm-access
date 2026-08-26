//! Shared monotonic clock and row-merge primitives.

use hashbrown::HashMap;

use super::*;

/// Compare two (timestamp, seq) clocks. Equal timestamps use `apply_seq`.
pub(crate) fn clock_ge(a_ms: i64, a_seq: u64, b_ms: i64, b_seq: u64) -> bool {
    a_ms > b_ms || (a_ms == b_ms && a_seq >= b_seq)
}

fn clock_gt(a_ms: i64, a_seq: u64, b_ms: i64, b_seq: u64) -> bool {
    a_ms > b_ms || (a_ms == b_ms && a_seq > b_seq)
}

fn tombstone_blocks(tombstone: Option<&Tombstone>, row_updated_at_ms: i64, apply_seq: u64) -> bool {
    tombstone.is_some_and(|tombstone| {
        clock_ge(tombstone.deleted_at_ms, tombstone.apply_seq, row_updated_at_ms, apply_seq)
    })
}

pub(super) fn insert_tombstone(
    tombstones: &mut HashMap<TombstoneKey, Tombstone>,
    key: TombstoneKey,
    incoming: Tombstone,
) {
    if tombstones.get(&key).is_none_or(|existing| {
        clock_ge(
            incoming.deleted_at_ms,
            incoming.apply_seq,
            existing.deleted_at_ms,
            existing.apply_seq,
        )
    }) {
        tombstones.insert(key, incoming);
    }
}

fn apply_incoming_token(
    current: &mut HashMap<String, TokenEntry>,
    tombstones: &HashMap<TombstoneKey, Tombstone>,
    tombstone_key: TombstoneKey,
    name: String,
    incoming: TokenEntry,
) -> bool {
    if tombstone_blocks(tombstones.get(&tombstone_key), incoming.updated_at_ms, incoming.apply_seq)
    {
        return false;
    }
    match current.get(&name) {
        Some(existing)
            if clock_gt(
                existing.updated_at_ms,
                existing.apply_seq,
                incoming.updated_at_ms,
                incoming.apply_seq,
            ) => {},
        _ => {
            current.insert(name, incoming);
            return true;
        },
    }
    false
}

pub(super) fn apply_incoming_kiro(
    current: &mut HashMap<String, KiroRoutingEntry>,
    tombstones: &HashMap<TombstoneKey, Tombstone>,
    incoming: KiroRoutingEntry,
) {
    let name = incoming.account_name.clone();
    if tombstone_blocks(
        tombstones.get(&TombstoneKey::KiroAccount(name.clone())),
        incoming.account_updated_at_ms,
        incoming.account_apply_seq,
    ) {
        return;
    }
    match current.get(&name) {
        Some(existing) => {
            current.insert(name, merge_kiro_entry(existing, &incoming));
        },
        None => {
            current.insert(name, incoming);
        },
    }
}

fn merge_kiro_entry(current: &KiroRoutingEntry, incoming: &KiroRoutingEntry) -> KiroRoutingEntry {
    let mut merged = current.clone();
    if clock_ge(
        incoming.account_updated_at_ms,
        incoming.account_apply_seq,
        current.account_updated_at_ms,
        current.account_apply_seq,
    ) {
        merged.account_name = incoming.account_name.clone();
        merged.profile_arn = incoming.profile_arn.clone();
        merged.user_id = incoming.user_id.clone();
        merged.status = incoming.status.clone();
        merged.request_max_concurrency = incoming.request_max_concurrency;
        merged.request_rpm_limit = incoming.request_rpm_limit;
        merged.request_min_start_interval_ms = incoming.request_min_start_interval_ms;
        merged.last_error = incoming.last_error.clone();
        merged.disabled = incoming.disabled;
        merged.minimum_remaining_credits_before_block =
            incoming.minimum_remaining_credits_before_block;
        merged.manual_usage_limit = incoming.manual_usage_limit;
        merged.pool_strategy = incoming.pool_strategy.clone();
        merged.api_region = incoming.api_region.clone();
        merged.proxy = incoming.proxy.clone();
        merged.routing_identity = incoming.routing_identity.clone();
        merged.last_refresh_at_ms = incoming.last_refresh_at_ms;
        merged.account_updated_at_ms = incoming.account_updated_at_ms;
        merged.account_apply_seq = incoming.account_apply_seq;
    }
    if clock_ge(
        incoming.status_refreshed_at_ms,
        incoming.status_apply_seq,
        current.status_refreshed_at_ms,
        current.status_apply_seq,
    ) {
        merged.cached_balance = incoming.cached_balance.clone();
        merged.cached_cache = incoming.cached_cache.clone();
        merged.status_refreshed_at_ms = incoming.status_refreshed_at_ms;
        merged.status_apply_seq = incoming.status_apply_seq;
    }
    merged
}

pub(super) fn apply_incoming_codex(
    current: &mut HashMap<String, CodexRoutingEntry>,
    tombstones: &HashMap<TombstoneKey, Tombstone>,
    incoming: CodexRoutingEntry,
) {
    let name = incoming.account_name.clone();
    if tombstone_blocks(
        tombstones.get(&TombstoneKey::CodexAccount(name.clone())),
        incoming.account_updated_at_ms,
        incoming.apply_seq,
    ) {
        return;
    }
    match current.get(&name) {
        Some(existing)
            if clock_gt(
                existing.account_updated_at_ms,
                existing.apply_seq,
                incoming.account_updated_at_ms,
                incoming.apply_seq,
            ) => {},
        _ => {
            current.insert(name, incoming);
        },
    }
}

pub(super) fn apply_incoming_group(
    groups: &mut HashMap<String, GroupEntry>,
    tombstones: &HashMap<TombstoneKey, Tombstone>,
    id: String,
    incoming: GroupEntry,
) {
    if tombstone_blocks(
        tombstones.get(&TombstoneKey::Group(id.clone())),
        incoming.updated_at_ms,
        incoming.apply_seq,
    ) {
        return;
    }
    match groups.get(&id) {
        Some(existing)
            if clock_gt(
                existing.updated_at_ms,
                existing.apply_seq,
                incoming.updated_at_ms,
                incoming.apply_seq,
            ) => {},
        _ => {
            groups.insert(id, incoming);
        },
    }
}

pub(super) fn apply_incoming_channel(
    channels: &mut HashMap<String, AnthropicChannelEntry>,
    tombstones: &HashMap<TombstoneKey, Tombstone>,
    incoming: AnthropicChannelEntry,
) {
    let name = incoming.channel_name.clone();
    if tombstone_blocks(
        tombstones.get(&TombstoneKey::Channel(name.clone())),
        incoming.updated_at_ms,
        incoming.apply_seq,
    ) {
        return;
    }
    match channels.get(&name) {
        Some(existing)
            if clock_gt(
                existing.updated_at_ms,
                existing.apply_seq,
                incoming.updated_at_ms,
                incoming.apply_seq,
            ) => {},
        _ => {
            channels.insert(name, incoming);
        },
    }
}

pub(super) fn apply_incoming_key(
    keys_by_id: &mut HashMap<String, KeyDispatchEntry>,
    keys_by_hash: &mut HashMap<String, String>,
    tombstones: &HashMap<TombstoneKey, Tombstone>,
    incoming: KeyDispatchEntry,
) {
    let id = incoming.key_id.clone();
    if tombstone_blocks(
        tombstones.get(&TombstoneKey::KeyId(id.clone())),
        incoming.key_updated_at_ms,
        incoming.apply_seq,
    ) || tombstone_blocks(
        tombstones.get(&TombstoneKey::KeyHash(incoming.key_hash.clone())),
        incoming.key_updated_at_ms,
        incoming.apply_seq,
    ) {
        return;
    }
    match keys_by_id.get(&id) {
        Some(existing) => {
            let mut merged = if clock_ge(
                incoming.key_updated_at_ms,
                incoming.apply_seq,
                existing.key_updated_at_ms,
                existing.apply_seq,
            ) {
                incoming.clone()
            } else {
                existing.clone()
            };
            merged.billable_tokens_used = existing
                .billable_tokens_used
                .max(incoming.billable_tokens_used);
            if existing.key_hash != merged.key_hash
                && keys_by_hash
                    .get(&existing.key_hash)
                    .is_some_and(|mapped_id| mapped_id == &existing.key_id)
            {
                keys_by_hash.remove(&existing.key_hash);
            }
            keys_by_hash.insert(merged.key_hash.clone(), merged.key_id.clone());
            keys_by_id.insert(id, merged);
        },
        None => {
            keys_by_hash.insert(incoming.key_hash.clone(), incoming.key_id.clone());
            keys_by_id.insert(id, incoming);
        },
    }
}

// Request snapshots can live for up to 7.2 hours after deterministic TTL
// jitter. Keep deletion clocks slightly longer so a failed Valkey DEL *and*
// generation INCR cannot resurrect a stale key/account after a full hydrate.
pub(super) const TOMBSTONE_RETENTION_MS: i64 = 8 * 60 * 60 * 1_000;

/// Merge a token delta without dropping absent rows or collecting tombstones.
pub(in crate::local_dispatch_cache) fn merge_delta_tokens(
    current: &mut DispatchReplica,
    incoming: TokenPlane,
) {
    let mut changed = false;
    for (name, entry) in incoming.kiro_auth {
        changed |= apply_incoming_token(
            &mut current.tokens.kiro_auth,
            &current.routing.tombstones,
            TombstoneKey::KiroAuth(name.clone()),
            name,
            entry,
        );
    }
    for (name, entry) in incoming.codex_auth {
        let access_expires_at_ms =
            llm_access_core::store::codex_auth_access_token_expires_at_ms(&entry.auth_json);
        let token_applied = apply_incoming_token(
            &mut current.tokens.codex_auth,
            &current.routing.tombstones,
            TombstoneKey::CodexAuth(name.clone()),
            name.clone(),
            entry,
        );
        if token_applied {
            if let (Some(account), Some(expires)) =
                (current.routing.codex_accounts.get_mut(&name), access_expires_at_ms)
            {
                account.access_expires_at_ms = Some(expires);
            }
        }
        changed |= token_applied;
    }
    if changed {
        current.tokens.token_epoch = current.tokens.token_epoch.saturating_add(1);
    }
}
