//! Persist Cursor conversation_id + checkpoint + KV blobs across Claude Code
//! turns.
//!
//! Official CLI keeps a ConversationStateStructure (blob-ID form) plus a
//! content-addressed blob store between Run streams. Without this, each Claude
//! turn is a fresh Cursor run that re-uploads the entire Anthropic history +
//! tools schema.

use std::{
    collections::{HashMap, VecDeque},
    sync::{LazyLock, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

mod persistence;
#[cfg(test)]
use persistence::{
    CURSOR_KV_HARD_MAX_BLOBS, PERSISTED_SWEEP_RUNS, PersistedConversation, b64_encode,
    expire_abandoned_persisted, persist_path,
};
use persistence::{
    flush_pending_persisted_deletes, load_persisted, log_persist_failure,
    maybe_expire_abandoned_persisted, persist_conversation, persist_conversation_if_current,
    queue_persisted_delete,
};

const IDLE_TTL_MS: u64 = 30 * 60 * 1000;
const MAX_CONVERSATIONS: usize = 10_000;
// Cursor's server-side KV store currently accepts at most 4096 blobs and
// roughly 64 MiB per conversation.  A conversation that gets that close to
// either ceiling is not recoverable by dropping entries locally: the remote
// store keeps the old blobs as well.  Rotate a binding before the hard limit
// so the next request can replay the Anthropic history on a clean Cursor
// conversation.  Leave enough headroom for a long tool-heavy turn between
// requests (and for small server-side accounting differences).
pub(crate) const CURSOR_KV_SOFT_MAX_BLOBS: usize = 3_840;
// The remote ceiling is not a sane local residency budget: `MAX_CONVERSATIONS`
// entries at the remote 64 MiB limit would be hundreds of GiB, so rotating only
// near that ceiling lets a handful of long sessions exhaust the process. Rotate
// far earlier and pay a more frequent history replay instead; the hard remote
// bounds still live in `persistence` as decoder guards.
pub(crate) const CURSOR_KV_SOFT_MAX_BYTES: usize = 8 * 1024 * 1024;
// Per-entry rotation alone cannot bound the store: entries are evicted by count
// and the byte ceiling applies to each conversation in isolation. Cap the sum
// of resident conversations so concurrency cannot outgrow the process budget.
const DEFAULT_STORE_MAX_TOTAL_BYTES: u64 = 200 * 1024 * 1024;
const STORE_MAX_TOTAL_BYTES_ENV: &str = "CCP_CURSOR_CONV_STORE_MAX_TOTAL_BYTES";

/// Opt-in retention of completed Cursor conversations in RAM and on disk.
/// Live drivers still own the state needed for an active tool exchange.
pub(crate) fn persistence_enabled() -> bool {
    #[cfg(test)]
    if TEST_PERSISTENCE_ENABLED.load(std::sync::atomic::Ordering::Relaxed) {
        return true;
    }
    crate::config::cursor_conversation_persistence_enabled()
}

fn store_max_total_bytes() -> usize {
    super::settings::env_u64(STORE_MAX_TOTAL_BYTES_ENV, DEFAULT_STORE_MAX_TOTAL_BYTES) as usize
}
#[derive(Debug, Clone, Default)]
pub struct CursorConversation {
    /// Cursor conversation_id (stable UUID for this Claude session).
    pub conversation_id: String,
    /// Latest `conversation_checkpoint_update` payload
    /// (ConversationStateStructure bytes).
    pub checkpoint: Option<Vec<u8>>,
    /// KV blob store shared across Runs for this conversation.
    pub blobs: HashMap<Vec<u8>, Vec<u8>>,
    pub last_seen: u64,
}

impl CursorConversation {
    fn fresh(last_seen: u64) -> Self {
        Self {
            conversation_id: uuid::Uuid::new_v4().to_string(),
            checkpoint: None,
            blobs: HashMap::new(),
            last_seen,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ConditionalPersist {
    Saved,
    StaleBinding,
    Failed(String),
}

#[derive(Default)]
struct Store {
    map: HashMap<String, CursorConversation>,
    order: VecDeque<String>,
    pins: HashMap<String, usize>,
}

static STORE: LazyLock<Mutex<Store>> = LazyLock::new(|| Mutex::new(Store::default()));

fn store_lock() -> std::sync::MutexGuard<'static, Store> {
    STORE.lock().unwrap_or_else(|e| e.into_inner())
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn touch_and_evict(store: &mut Store, session_id: &str, now: u64) {
    if let Some(entry) = store.map.get_mut(session_id) {
        entry.last_seen = now;
    }
    let mut remaining = store.order.len();
    while store.map.len() > MAX_CONVERSATIONS && remaining > 0 {
        remaining -= 1;
        if let Some(evict) = store.order.pop_front() {
            if store.pins.contains_key(&evict) {
                store.order.push_back(evict);
            } else {
                let removed = store.map.remove(&evict);
                queue_persisted_delete(&evict, removed.as_ref());
            }
        } else {
            break;
        }
    }
    // Drop idle entries opportunistically when touched.
    let stale: Vec<String> = store
        .map
        .iter()
        .filter(|(key, v)| {
            !store.pins.contains_key(*key) && now.saturating_sub(v.last_seen) > IDLE_TTL_MS
        })
        .map(|(k, _)| k.clone())
        .collect();
    for key in stale {
        if key == session_id {
            continue;
        }
        let removed = store.map.remove(&key);
        store.order.retain(|item| item != &key);
        queue_persisted_delete(&key, removed.as_ref());
    }
    evict_to_total_budget(store, Some(session_id));
}

/// Drop the coldest bindings until the resident total fits the budget.
///
/// `order` tracks insertion, not use: `touch_and_evict` refreshes `last_seen`
/// without repositioning the deque, so recency comes from `last_seen` and the
/// coldest entries are evicted first. Pinned bindings back a live driver and
/// the just-touched session is the caller's own working set, so both are kept
/// even when that leaves the total above budget; a request cannot be served by
/// evicting the binding it is about to use.
fn evict_to_total_budget(store: &mut Store, session_id: Option<&str>) {
    let budget = store_max_total_bytes();
    // Runs on every request under `STORE`, so the in-budget path stays a single
    // pass with no allocation; the candidate sort happens only when over budget.
    let mut total = 0usize;
    let mut evictable = 0usize;
    for (key, conv) in &store.map {
        let bytes = conversation_resident_bytes(conv);
        total = total.saturating_add(bytes);
        if Some(key.as_str()) != session_id && !store.pins.contains_key(key) {
            evictable += 1;
        }
    }
    if total <= budget || evictable == 0 {
        return;
    }
    let mut candidates: Vec<(u64, String)> = Vec::with_capacity(evictable);
    candidates.extend(
        store
            .map
            .iter()
            .filter(|(key, _)| Some(key.as_str()) != session_id && !store.pins.contains_key(*key))
            .map(|(key, conv)| (conv.last_seen, key.clone())),
    );
    candidates.sort_unstable();
    for (_, key) in candidates {
        if total <= budget {
            break;
        }
        let removed = store.map.remove(&key);
        store.order.retain(|item| item != &key);
        if let Some(conv) = removed.as_ref() {
            total = total.saturating_sub(conversation_resident_bytes(conv));
        }
        queue_persisted_delete(&key, removed.as_ref());
    }
}

fn blob_total_bytes(blobs: &HashMap<Vec<u8>, Vec<u8>>) -> usize {
    blobs
        .values()
        .fold(0usize, |total, value| total.saturating_add(value.len()))
}

/// Resident cost of one binding: blob payloads plus the opaque checkpoint.
///
/// Blob keys and the session id are bounded and small next to the payloads, so
/// they are deliberately not counted; this tracks what actually grows.
fn conversation_resident_bytes(conv: &CursorConversation) -> usize {
    blob_total_bytes(&conv.blobs)
        .saturating_add(conv.checkpoint.as_ref().map_or(0, |bytes| bytes.len()))
}

#[cfg(test)]
fn store_resident_bytes(store: &Store) -> usize {
    store
        .map
        .values()
        .fold(0usize, |total, conv| total.saturating_add(conversation_resident_bytes(conv)))
}

fn kv_store_near_limit(conv: &CursorConversation) -> bool {
    conv.blobs.len() >= CURSOR_KV_SOFT_MAX_BLOBS
        || blob_total_bytes(&conv.blobs) >= CURSOR_KV_SOFT_MAX_BYTES
}

/// Return diagnostic counts when a local snapshot approaches the server KV
/// ceiling. Cursor's remote KV store is append-only for a conversation id, so
/// deleting local entries cannot release the server-side quota; the caller
/// always rotates the binding.
fn kv_store_stats_for_rotation(conv: &CursorConversation) -> (usize, usize) {
    if !kv_store_near_limit(conv) {
        return (0, 0);
    }
    // Avoid scanning opaque checkpoint bytes here. A checkpoint can be tens
    // of MiB and the blob map can contain thousands of entries; a byte-pattern
    // scan would turn recovery into an accidental O(N*M) latency spike.
    // Rotation is unconditional, so reachability is deliberately unknown.
    (conv.blobs.len(), 0)
}

/// Rotate an oversized binding atomically with respect to live drivers. A
/// pinned conversation is never rebound under an active stream; its driver
/// surfaces the bounded KV error and the normal late-retry path rotates it once
/// the stream has closed.
fn normalize_kv_store(
    session_id: &str,
    expected_conversation_id: &str,
) -> Option<CursorConversation> {
    let now = now_millis();
    let (removed, reachable) = {
        let mut store = store_lock();
        let is_pinned = store.pins.contains_key(session_id);
        let entry = store.map.get_mut(session_id)?;
        if entry.conversation_id != expected_conversation_id
            || is_pinned
            || !kv_store_near_limit(entry)
        {
            return Some(entry.clone());
        }

        // Either the checkpoint references too many values or has no
        // recognizable ids.  A fresh conversation is the only reliable way
        // to clear Cursor's remote blob store; a local GC would leave those
        // remote values counted against the same conversation id. The caller
        // replays the complete Anthropic history because checkpoint is empty.
        let (removed, reachable) = kv_store_stats_for_rotation(entry);
        let fresh = CursorConversation::fresh(now);
        entry.clone_from(&fresh);
        (removed, reachable)
    };

    persist_latest(session_id);
    // The durable write is intentionally outside `STORE` because a large blob
    // snapshot can take noticeable time.  A concurrent reset may therefore
    // have replaced this binding while the file was being written.  Never
    // hand that stale UUID to the caller: fetch the current binding after the
    // write and let the caller build its request from the winner.
    let snapshot = {
        let store = store_lock();
        let current = store.map.get(session_id)?;
        current.clone()
    };
    let mut fields = serde_json::Map::from_iter([
        ("sessionId".into(), serde_json::json!(session_id)),
        ("conversationId".into(), serde_json::json!(expected_conversation_id)),
        ("removed".into(), serde_json::json!(removed)),
        ("reachable".into(), serde_json::json!(reachable)),
        ("remaining".into(), serde_json::json!(snapshot.blobs.len())),
        ("rotated".into(), serde_json::json!(true)),
    ]);
    fields.insert("newConversationId".into(), serde_json::json!(&snapshot.conversation_id));
    crate::logging::create_logger("cursor").warn("cursor_kv_store_normalized", Some(fields));
    Some(snapshot)
}

/// Get or create the Cursor conversation binding for a Claude session id.
pub fn get_or_create(session_id: &str) -> CursorConversation {
    if !persistence_enabled() {
        return CursorConversation::fresh(now_millis());
    }
    let now = now_millis();
    maybe_expire_abandoned_persisted(now);
    let mut store = store_lock();
    // If an in-memory binding crossed its idle TTL, it is authoritative for
    // this process and must not be resurrected from the older JSON snapshot
    // below.  The deferred unlink is flushed after releasing `STORE`; skip
    // the disk lookup in this branch so the old checkpoint cannot win the
    // race before that flush runs.
    let mut discard_persisted = false;
    if let Some(existing) = store.map.get(session_id).cloned() {
        if store.pins.contains_key(session_id)
            || now.saturating_sub(existing.last_seen) <= IDLE_TTL_MS
        {
            touch_and_evict(&mut store, session_id, now);
            drop(store);
            flush_pending_persisted_deletes();
            return existing;
        }
        let removed = store.map.remove(session_id);
        store.order.retain(|item| item != session_id);
        queue_persisted_delete(session_id, removed.as_ref());
        discard_persisted = true;
    }
    if !discard_persisted {
        if let Some(disk) = load_persisted(session_id) {
            if now.saturating_sub(disk.last_seen) <= IDLE_TTL_MS {
                store.order.push_back(session_id.to_string());
                store.map.insert(session_id.to_string(), disk.clone());
                touch_and_evict(&mut store, session_id, now);
                drop(store);
                flush_pending_persisted_deletes();
                return disk;
            }
            queue_persisted_delete(session_id, None);
        }
    }
    let created = CursorConversation::fresh(now);
    store.order.push_back(session_id.to_string());
    store.map.insert(session_id.to_string(), created.clone());
    touch_and_evict(&mut store, session_id, now);
    // Filesystem persistence acquires `PERSIST_WRITE_LOCK` and re-reads the
    // store. Release `STORE` first to keep the lock order consistent with all
    // other snapshot writers.
    drop(store);
    flush_pending_persisted_deletes();
    persist_latest(session_id);
    created
}

pub fn get(session_id: &str) -> Option<CursorConversation> {
    if !persistence_enabled() {
        return None;
    }
    let now = now_millis();
    flush_pending_persisted_deletes();
    let mut store = store_lock();
    if let Some(existing) = store.map.get(session_id).cloned() {
        if !store.pins.contains_key(session_id)
            && now.saturating_sub(existing.last_seen) > IDLE_TTL_MS
        {
            let removed = store.map.remove(session_id);
            store.order.retain(|item| item != session_id);
            queue_persisted_delete(session_id, removed.as_ref());
            drop(store);
            flush_pending_persisted_deletes();
            return None;
        }
        touch_and_evict(&mut store, session_id, now);
        drop(store);
        flush_pending_persisted_deletes();
        return Some(existing);
    }
    let Some(disk) = load_persisted(session_id) else {
        drop(store);
        flush_pending_persisted_deletes();
        return None;
    };
    if now.saturating_sub(disk.last_seen) > IDLE_TTL_MS {
        queue_persisted_delete(session_id, None);
        drop(store);
        flush_pending_persisted_deletes();
        return None;
    }
    store.order.push_back(session_id.to_string());
    store.map.insert(session_id.to_string(), disk.clone());
    touch_and_evict(&mut store, session_id, now);
    drop(store);
    flush_pending_persisted_deletes();
    Some(disk)
}

/// Keep one live Cursor conversation binding resident until its driver exits.
///
/// The expected id prevents a stale starter from pinning a replacement binding
/// created after a reset.
pub(crate) fn pin(session_id: &str, expected_conversation_id: &str) -> Option<ConversationLease> {
    if !persistence_enabled() {
        // Generation ownership remains enforced by the live registry; disabled
        // retention never allocates a second copy of its checkpoint or KV blobs.
        return Some(ConversationLease {
            session_id: None,
        });
    }
    let now = now_millis();
    let mut store = store_lock();
    let entry = store.map.get_mut(session_id)?;
    if entry.conversation_id != expected_conversation_id {
        return None;
    }
    entry.last_seen = now;
    *store.pins.entry(session_id.to_string()).or_default() += 1;
    Some(ConversationLease {
        session_id: Some(session_id.to_string()),
    })
}

#[derive(Debug)]
pub(crate) struct ConversationLease {
    session_id: Option<String>,
}

impl Drop for ConversationLease {
    fn drop(&mut self) {
        let Some(session_id) = self.session_id.as_ref() else { return };
        let mut store = store_lock();
        let Some(count) = store.pins.get_mut(session_id) else {
            return;
        };
        *count = count.saturating_sub(1);
        if *count == 0 {
            store.pins.remove(session_id);
            evict_to_total_budget(&mut store, None);
        }
        drop(store);
        flush_pending_persisted_deletes();
    }
}

fn ensure_entry<'a>(
    store: &'a mut Store,
    session_id: &str,
    now: u64,
) -> &'a mut CursorConversation {
    if !store.map.contains_key(session_id) {
        store.order.push_back(session_id.to_string());
        store
            .map
            .insert(session_id.to_string(), CursorConversation::fresh(now));
    }
    store.map.get_mut(session_id).expect("just inserted")
}

fn persist_latest(session_id: &str) {
    if let Err(error) = persist_conversation(session_id) {
        log_persist_failure(session_id, &error);
    }
}

/// Apply one binding-checked mutation and keep memory aligned with durable
/// state if the snapshot write fails.
fn update_if_current<T>(
    session_id: &str,
    expected_conversation_id: &str,
    update: impl FnOnce(&mut CursorConversation) -> T,
    rollback: impl FnOnce(&mut CursorConversation, &CursorConversation, T),
) -> ConditionalPersist {
    if !persistence_enabled() {
        return ConditionalPersist::Saved;
    }
    // STORE mutation ─► snapshot ─► durable conditional write
    //                                    ├─ success ─► Saved
    //                                    ├─ rebound ─► StaleBinding
    //                                    └─ I/O error ─► rollback only if
    //                                                    our value is visible
    let now = now_millis();
    let (written, previous) = {
        let mut store = store_lock();
        let Some(entry) = store.map.get_mut(session_id) else {
            return ConditionalPersist::StaleBinding;
        };
        if entry.conversation_id != expected_conversation_id {
            return ConditionalPersist::StaleBinding;
        }
        let previous = update(entry);
        entry.last_seen = now;
        let written = entry.clone();
        touch_and_evict(&mut store, session_id, now);
        (written, previous)
    };

    match persist_conversation_if_current(session_id, expected_conversation_id) {
        Ok(true) => ConditionalPersist::Saved,
        Ok(false) => ConditionalPersist::StaleBinding,
        Err(error) => {
            let mut store = store_lock();
            if let Some(entry) = store.map.get_mut(session_id)
                && entry.conversation_id == expected_conversation_id
            {
                rollback(entry, &written, previous);
            }
            drop(store);
            log_persist_failure(session_id, &error);
            ConditionalPersist::Failed(error.to_string())
        },
    }
}

/// Persist the latest checkpoint bytes for a Claude session.
pub fn save_checkpoint(session_id: &str, checkpoint: Vec<u8>) {
    if !persistence_enabled() {
        return;
    }
    if checkpoint.is_empty() {
        return;
    }
    let now = now_millis();
    {
        let mut store = store_lock();
        let entry = ensure_entry(&mut store, session_id, now);
        entry.checkpoint = Some(checkpoint);
        entry.last_seen = now;
        touch_and_evict(&mut store, session_id, now);
    }
    persist_latest(session_id);
}

/// Persist only if the live driver's original conversation binding is current.
pub(crate) fn save_checkpoint_if_current(
    session_id: &str,
    expected_conversation_id: &str,
    checkpoint: Vec<u8>,
) -> ConditionalPersist {
    if checkpoint.is_empty() {
        return ConditionalPersist::Failed("checkpoint was empty".into());
    }
    update_if_current(
        session_id,
        expected_conversation_id,
        |entry| entry.checkpoint.replace(checkpoint),
        |entry, written, previous| {
            if entry.checkpoint == written.checkpoint {
                entry.checkpoint = previous;
            }
        },
    )
}

/// Drop a stored checkpoint while keeping `conversation_id` and KV blobs.
///
/// ClientOnly (Workflow/Skill) teardown must not resume an in-flight MCP exec
/// on the next Anthropic turn. Native BiDi runs still call [`save_checkpoint`].
pub fn clear_checkpoint(session_id: &str) {
    if !persistence_enabled() {
        return;
    }
    let now = now_millis();
    {
        let mut store = store_lock();
        let Some(entry) = store.map.get_mut(session_id) else {
            return;
        };
        entry.checkpoint = None;
        entry.last_seen = now;
        touch_and_evict(&mut store, session_id, now);
    }
    persist_latest(session_id);
}

pub(crate) fn clear_checkpoint_if_current(
    session_id: &str,
    expected_conversation_id: &str,
) -> ConditionalPersist {
    update_if_current(
        session_id,
        expected_conversation_id,
        |entry| entry.checkpoint.take(),
        |entry, written, previous| {
            if entry.checkpoint == written.checkpoint {
                entry.checkpoint = previous;
            }
        },
    )
}

/// Forget an unrecoverable Cursor conversation binding.
///
/// The next request for this Claude session gets a new Cursor conversation id
/// and replays its full Anthropic history instead of reusing poisoned state.
pub fn reset(session_id: &str) {
    if !persistence_enabled() {
        return;
    }
    let now = now_millis();
    let fresh = CursorConversation::fresh(now);
    {
        let mut store = store_lock();
        if !store.order.iter().any(|item| item == session_id) {
            store.order.push_back(session_id.to_string());
        }
        store.map.insert(session_id.to_string(), fresh);
    }
    persist_latest(session_id);
}

/// Merge KV blobs into the conversation store (set_blob wins).
pub fn merge_blobs(session_id: &str, blobs: &HashMap<Vec<u8>, Vec<u8>>) {
    if !persistence_enabled() {
        return;
    }
    if blobs.is_empty() {
        return;
    }
    let now = now_millis();
    {
        let mut store = store_lock();
        let entry = ensure_entry(&mut store, session_id, now);
        for (id, data) in blobs {
            entry.blobs.insert(id.clone(), data.clone());
        }
        entry.last_seen = now;
        touch_and_evict(&mut store, session_id, now);
    }
    persist_latest(session_id);
}

/// Merge blobs only while the live driver's original binding is current.
pub(crate) fn merge_blobs_if_current(
    session_id: &str,
    expected_conversation_id: &str,
    blobs: &HashMap<Vec<u8>, Vec<u8>>,
) -> ConditionalPersist {
    if blobs.is_empty() {
        return ConditionalPersist::Saved;
    }
    update_if_current(
        session_id,
        expected_conversation_id,
        |entry| {
            blobs
                .iter()
                .map(|(id, data)| (id.clone(), entry.blobs.insert(id.clone(), data.clone())))
                .collect::<Vec<_>>()
        },
        |entry, written, replaced| {
            for (id, previous) in replaced {
                if entry.blobs.get(&id) != written.blobs.get(&id) {
                    continue;
                }
                match previous {
                    Some(previous) => {
                        entry.blobs.insert(id, previous);
                    },
                    None => {
                        entry.blobs.remove(&id);
                    },
                }
            }
        },
    )
}

/// Snapshot used when opening a new Cursor Run.
#[derive(Debug, Clone, Default)]
pub struct RunContinuation {
    pub conversation_id: Option<String>,
    /// Opaque ConversationStateStructure protobuf bytes (empty = fresh turn).
    pub conversation_state: Vec<u8>,
    pub pre_fetched_blobs: Vec<(Vec<u8>, Vec<u8>)>,
    /// True when we have a prior checkpoint — prompt should be delta-only.
    pub has_checkpoint: bool,
}

pub fn continuation_for(session_id: Option<&str>) -> RunContinuation {
    let Some(session_id) = session_id.filter(|s| !s.is_empty()) else {
        return RunContinuation::default();
    };
    if !persistence_enabled() {
        return RunContinuation {
            conversation_id: Some(uuid::Uuid::new_v4().to_string()),
            ..RunContinuation::default()
        };
    }
    let initial = get_or_create(session_id);
    // A completed run is no longer pinned, so this is the safe point to
    // compact stale checkpoint-unreachable blobs or rotate the remote Cursor
    // conversation before constructing the next request.  If a concurrent
    // reset won the binding race, fetch its replacement rather than sending
    // the stale snapshot we first observed.
    let conv = normalize_kv_store(session_id, &initial.conversation_id)
        .unwrap_or_else(|| get_or_create(session_id));
    let has_checkpoint = conv.checkpoint.as_ref().is_some_and(|c| !c.is_empty());
    RunContinuation {
        conversation_id: Some(conv.conversation_id),
        conversation_state: conv.checkpoint.unwrap_or_default(),
        pre_fetched_blobs: conv.blobs.into_iter().collect(),
        has_checkpoint,
    }
}

#[cfg(test)]
pub fn reset_for_test() {
    let mut store = store_lock();
    // Preserve pinned sessions: a concurrent driver test holds a lease, and a
    // global wipe would sever its conversation binding mid-run (the
    // "binding changed while a live Run was active" test flake).
    let pinned: std::collections::HashSet<String> = store.pins.keys().cloned().collect();
    store.map.retain(|key, _| pinned.contains(key));
    store.order.retain(|key| pinned.contains(key));
    drop(store);
    // Test cases frequently swap `CCP_CURSOR_CONV_DIR` to a fresh temporary
    // directory. Do not let a deferred unlink from a previous case target the
    // next case's directory.
    persistence::reset_for_test();
}

/// Test-only restart simulation: drop in-memory state so the next lookup must
/// reload from disk — without severing concurrently pinned sessions.
#[cfg(test)]
fn drop_unpinned_in_memory_for_test() {
    let mut store = store_lock();
    let pinned: std::collections::HashSet<String> = store.pins.keys().cloned().collect();
    store.map.retain(|key, _| pinned.contains(key));
    store.order.retain(|key| pinned.contains(key));
}

#[cfg(test)]
pub(crate) static STORE_TEST_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

#[cfg(test)]
mod tests;

#[cfg(test)]
static TEST_PERSISTENCE_ENABLED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Existing continuation tests explicitly opt in, just like operators do.
#[cfg(test)]
pub(crate) fn enable_persistence_for_test() -> PersistenceTestGuard {
    let lock = STORE_TEST_LOCK
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    TEST_PERSISTENCE_ENABLED.store(true, std::sync::atomic::Ordering::Relaxed);
    PersistenceTestGuard {
        _lock: lock,
    }
}

#[cfg(test)]
pub(crate) struct PersistenceTestGuard {
    _lock: std::sync::MutexGuard<'static, ()>,
}

#[cfg(test)]
impl Drop for PersistenceTestGuard {
    fn drop(&mut self) {
        reset_for_test();
        TEST_PERSISTENCE_ENABLED.store(false, std::sync::atomic::Ordering::Relaxed);
    }
}
