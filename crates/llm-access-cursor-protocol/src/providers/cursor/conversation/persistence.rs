//! Durable snapshot storage and stale-file cleanup.

use std::{
    collections::HashMap,
    io::{self, Write},
    path::PathBuf,
    sync::{
        LazyLock, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use base64::Engine;
use sha2::{Digest, Sha256};

use super::{CursorConversation, IDLE_TTL_MS, store_lock};

const PERSISTED_SWEEP_INTERVAL_MS: u64 = 60_000;

// Keep persisted-state decoding bounded even when a stale/corrupt JSON file
// was left by an older build. These mirror the local live KV reply ceilings;
// snapshots at or below the limits are still loaded and then proactively
// rotated by `normalize_kv_store` when they cross the soft threshold.
pub(super) const CURSOR_KV_HARD_MAX_BLOBS: usize = 4_096;
const CURSOR_KV_HARD_MAX_BYTES: usize = 64 * 1024 * 1024;
// Live frame handling rejects checkpoints above this size. Apply the same
// bound while loading a persisted snapshot so a hand-edited/corrupt file
// cannot allocate an unbounded opaque protobuf before the next request.
const CURSOR_CHECKPOINT_MAX_BYTES: usize = 32 * 1024 * 1024;
// Base64 expands the 64 MiB blob budget and 32 MiB checkpoint budget to just
// over 170 MiB once JSON keys/separators are included. Keep a bounded decoder
// guard, but leave enough room for a valid near-ceiling snapshot.
const MAX_PERSISTED_JSON_BYTES: usize = 192 * 1024 * 1024;
static LAST_PERSISTED_SWEEP_MS: AtomicU64 = AtomicU64::new(0);
#[cfg(test)]
pub(super) static PERSISTED_SWEEP_RUNS: AtomicU64 = AtomicU64::new(0);

// Lock/order map
//
// writer: STORE(write) ─► release ─► FS lock ─► STORE(read) ─► disk
// delete:                          FS lock ─► STORE(read) ─► unlink
//
// No path may acquire PERSIST_WRITE_LOCK while it still owns STORE.
// Snapshot construction happens under `STORE`, while the durable write is
// intentionally performed after releasing that mutex (blob values can be
// large).  Serialize the filesystem side of those writes and re-read the
// current in-memory binding before writing so an older, slower snapshot can
// never overwrite a newer checkpoint/blob update or a rotated conversation.
// Keep this lock separate from `STORE`: callers must not hold `STORE` while
// acquiring it, otherwise a concurrent conditional writer could deadlock.
static PERSIST_WRITE_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

/// Files that should be removed once the filesystem write lock is available.
///
/// Conversation eviction runs while `STORE` is held.  Taking
/// `PERSIST_WRITE_LOCK` from that critical section would invert the lock order
/// used by snapshot writers (`PERSIST_WRITE_LOCK` -> `STORE`) and can deadlock
/// an in-flight writer.  Eviction therefore only queues a conditional delete;
/// the queue is drained after the store guard is released.  The binding
/// metadata captured at eviction time prevents a newly-created/rebound
/// conversation with the same session id from losing its file.
#[derive(Debug, Clone)]
struct PendingPersistDelete {
    session_id: String,
    conversation_id: Option<String>,
}

static PENDING_PERSIST_DELETES: LazyLock<Mutex<Vec<PendingPersistDelete>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));
// Most continuation lookups have no deferred unlink to flush.  Keep a cheap
// lock-free hint so those hot paths do not contend on `PERSIST_WRITE_LOCK`
// (which may be held while a large snapshot is serialized and fsynced).  The
// queue mutex remains authoritative; this flag is only an optimization.
static PENDING_PERSIST_DELETES_READY: AtomicBool = AtomicBool::new(false);

#[cfg(test)]
pub(super) fn reset_for_test() {
    let mut pending = PENDING_PERSIST_DELETES
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    pending.clear();
    PENDING_PERSIST_DELETES_READY.store(false, Ordering::Release);
    LAST_PERSISTED_SWEEP_MS.store(0, Ordering::Relaxed);
    PERSISTED_SWEEP_RUNS.store(0, Ordering::Relaxed);
}

pub(super) fn persist_dir() -> Option<PathBuf> {
    if !super::persistence_enabled() {
        return None;
    }
    if let Ok(dir) = std::env::var("CCP_CURSOR_CONV_DIR") {
        let path = PathBuf::from(dir);
        if !path.as_os_str().is_empty() {
            return Some(path);
        }
    }
    if cfg!(test) {
        return None;
    }
    Some(
        crate::paths::state_dir()
            .join("cursor")
            .join("conversations"),
    )
}

pub(super) fn persist_path(session_id: &str) -> Option<PathBuf> {
    let dir = persist_dir()?;
    let digest = Sha256::digest(session_id.as_bytes());
    Some(dir.join(format!("{digest:x}.json")))
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct PersistedConversation {
    pub(super) session_id: String,
    pub(super) conversation_id: String,
    pub(super) checkpoint_b64: Option<String>,
    pub(super) blobs_b64: Vec<(String, String)>,
    pub(super) last_seen: u64,
}

pub(super) fn b64_encode(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn b64_decode(s: &str) -> Option<Vec<u8>> {
    base64::engine::general_purpose::STANDARD.decode(s).ok()
}

fn persist_conversation_unlocked(session_id: &str, conv: &CursorConversation) -> io::Result<()> {
    let Some(path) = persist_path(session_id) else {
        return Ok(());
    };
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))?;
        }
    }
    let dto = PersistedConversation {
        session_id: session_id.to_string(),
        conversation_id: conv.conversation_id.clone(),
        checkpoint_b64: conv.checkpoint.as_deref().map(b64_encode),
        blobs_b64: conv
            .blobs
            .iter()
            .map(|(k, v)| (b64_encode(k), b64_encode(v)))
            .collect(),
        last_seen: conv.last_seen,
    };
    let json = serde_json::to_vec(&dto).map_err(io::Error::other)?;
    let tmp = path.with_extension(format!("json.{}.tmp", uuid::Uuid::new_v4()));
    let write_result = (|| -> io::Result<()> {
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))?;
        }
        file.write_all(&json)?;
        file.sync_all()?;
        std::fs::rename(&tmp, &path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
            if let Some(parent) = path.parent() {
                std::fs::File::open(parent)?.sync_all()?;
            }
        }
        Ok(())
    })();
    if write_result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    write_result
}

fn persist_write_lock() -> std::sync::MutexGuard<'static, ()> {
    PERSIST_WRITE_LOCK
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
}

pub(super) fn queue_persisted_delete(session_id: &str, conversation: Option<&CursorConversation>) {
    let pending = PendingPersistDelete {
        session_id: session_id.to_string(),
        conversation_id: conversation.map(|entry| entry.conversation_id.clone()),
    };
    let mut queue = PENDING_PERSIST_DELETES
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    // Keep one entry per `(session, binding)`; repeated eviction passes should
    // not grow an unbounded queue while the persistence directory is blocked.
    if !queue.iter().any(|existing| {
        existing.session_id == pending.session_id
            && existing.conversation_id == pending.conversation_id
    }) {
        queue.push(pending);
    }
    // Store the hint while holding the queue mutex.  The drainer clears it
    // under that same mutex, so a producer racing a drain cannot have its
    // newly queued entry hidden by a later `false` store.
    PENDING_PERSIST_DELETES_READY.store(!queue.is_empty(), Ordering::Release);
}

/// Drain conditional deletes while the caller owns `PERSIST_WRITE_LOCK`.
/// `STORE` is acquired only after that lock, matching all snapshot writers.
fn flush_pending_persisted_deletes_locked() {
    let pending = {
        let mut queue = PENDING_PERSIST_DELETES
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let pending = std::mem::take(&mut *queue);
        // Clear the fast-path hint before releasing the queue mutex.  Any
        // producer that queues after this point acquires the mutex later and
        // publishes `true` again, preventing a lost flush notification.
        PENDING_PERSIST_DELETES_READY.store(false, Ordering::Release);
        pending
    };
    for pending in pending {
        let store = store_lock();
        // A reload of the *same* binding still owns this file, so preserve it.
        // A replacement binding, however, must not inherit an evicted
        // conversation's durable snapshot: remove the stale file before the
        // replacement gets persisted.  Compare the on-disk owner before the
        // unlink as well: a replacement may already have written its fresh
        // snapshot after this delete was queued, and deleting by session id
        // alone would erase that newer state.
        let current = store.map.get(&pending.session_id);
        let same_binding = pending
            .conversation_id
            .as_deref()
            .zip(current)
            .is_some_and(|(expected, current)| current.conversation_id == expected);
        let pinned = store.pins.contains_key(&pending.session_id);
        let should_delete = if pinned || same_binding {
            false
        } else if let Some(path) = persist_path(&pending.session_id) {
            // The path is deterministic for this session. A malformed or
            // concurrently replaced file is left untouched rather than
            // turning a bookkeeping race into data loss.
            let on_disk = std::fs::read(path)
                .ok()
                .and_then(|bytes| serde_json::from_slice::<PersistedConversation>(&bytes).ok());
            match (pending.conversation_id.as_deref(), current, on_disk.as_ref()) {
                // An evicted in-memory binding: unlink only the exact old
                // snapshot. If a replacement already won the file race, keep
                // its checkpoint for the next continuation.
                (Some(expected), _, Some(dto)) => {
                    dto.session_id == pending.session_id && dto.conversation_id == expected
                },
                // An expired disk-only binding has no owner metadata. Delete
                // it when the file is not the current resident binding. If a
                // replacement already persisted its own snapshot, preserve
                // that newer DTO; otherwise remove the stale bytes before a
                // process crash can resurrect them on restart.
                (None, None, Some(dto)) => dto.session_id == pending.session_id,
                (None, Some(current), Some(dto)) => {
                    dto.session_id != pending.session_id
                        || dto.conversation_id != current.conversation_id
                },
                (None, Some(_), None) => false,
                // Unknown/corrupt bytes are retained for a later TTL sweep.
                (_, _, None) => false,
            }
        } else {
            false
        };
        if should_delete {
            if let Some(path) = persist_path(&pending.session_id) {
                let _ = std::fs::remove_file(path);
            }
        }
        // Keep the filesystem operation in the same `PERSIST_WRITE_LOCK` /
        // `STORE` order as writers. It is a single unlink and avoids a race
        // with a concurrent load/rebind between the check and removal.
        drop(store);
    }
}

pub(super) fn flush_pending_persisted_deletes() {
    if !PENDING_PERSIST_DELETES_READY.load(Ordering::Acquire) {
        return;
    }
    let _write_guard = persist_write_lock();
    // Another flusher may have drained the queue while we waited for the
    // serialized filesystem lock.  Avoid taking `STORE` in that case.
    if !PENDING_PERSIST_DELETES_READY.load(Ordering::Acquire) {
        return;
    }
    flush_pending_persisted_deletes_locked();
}

/// Persist the latest state currently bound to `session_id`.
///
/// Re-reading the map while the serialized write lock is held makes the latest
/// mutation win; if the entry was evicted, there is no reason to resurrect its
/// disk file. Callers deliberately cannot supply a snapshot, which removes the
/// stale-writer footgun at the API boundary.
pub(super) fn persist_conversation(session_id: &str) -> io::Result<()> {
    let _write_guard = persist_write_lock();
    flush_pending_persisted_deletes_locked();
    let snapshot = {
        let store = store_lock();
        store.map.get(session_id).cloned()
    };
    let Some(snapshot) = snapshot else {
        return Ok(());
    };
    persist_conversation_unlocked(session_id, &snapshot)
}

/// Persist only while the live driver's conversation binding is still the
/// expected one. If another writer changed checkpoint/blob contents without
/// rotating the binding, persist that newer in-memory snapshot. A changed
/// conversation id is a genuine stale binding and must not be written by the
/// old driver.
pub(super) fn persist_conversation_if_current(
    session_id: &str,
    expected_conversation_id: &str,
) -> io::Result<bool> {
    // expected binding ─► current? ── no ─► stale/no write
    //                          └── yes ─► persist newest in-memory snapshot
    let _write_guard = persist_write_lock();
    flush_pending_persisted_deletes_locked();
    let snapshot = {
        let store = store_lock();
        let Some(current) = store.map.get(session_id).cloned() else {
            return Ok(false);
        };
        if current.conversation_id != expected_conversation_id {
            return Ok(false);
        }
        current
    };
    persist_conversation_unlocked(session_id, &snapshot).map(|()| true)
}

pub(super) fn log_persist_failure(session_id: &str, error: &io::Error) {
    crate::logging::create_logger("cursor").warn(
        "conversation_persist_failed",
        Some(serde_json::Map::from_iter([
            ("sessionId".into(), serde_json::json!(session_id)),
            ("error".into(), serde_json::json!(error.to_string())),
        ])),
    );
}

pub(super) fn expire_abandoned_persisted(now: u64) {
    #[cfg(test)]
    PERSISTED_SWEEP_RUNS.fetch_add(1, Ordering::Relaxed);
    flush_pending_persisted_deletes();
    let Some(dir) = persist_dir() else {
        return;
    };
    // Directory enumeration and JSON decoding can be expensive when a prior
    // process left thousands of large blob snapshots. Do that work without the
    // global write lock; each candidate is re-read and checked while the lock
    // is held immediately before unlinking.
    let Ok(paths) = std::fs::read_dir(dir).map(|entries| {
        entries
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("json"))
            .collect::<Vec<_>>()
    }) else {
        return;
    };
    for path in paths {
        let _write_guard = persist_write_lock();
        // A writer may have replaced this file after enumeration. Re-read the
        // current bytes under the same lock so an old parsed DTO can never
        // cause a fresh snapshot to be removed.
        let Ok(bytes) = std::fs::read(&path) else {
            continue;
        };
        let Ok(dto) = serde_json::from_slice::<PersistedConversation>(&bytes) else {
            continue;
        };
        if now.saturating_sub(dto.last_seen) <= IDLE_TTL_MS {
            continue;
        }
        // Re-check the in-memory binding while the write lock is held. A
        // request may have loaded/pinned/touched this session after the
        // directory scan began; deleting it based on an old snapshot would
        // erase a live continuation or race a subsequent rename.
        let store = store_lock();
        let should_delete = match store.map.get(&dto.session_id) {
            Some(current) => {
                !store.pins.contains_key(&dto.session_id)
                    && now.saturating_sub(current.last_seen) > IDLE_TTL_MS
            },
            None => !store.pins.contains_key(&dto.session_id),
        };
        if should_delete {
            let _ = std::fs::remove_file(path);
        }
        drop(store);
    }
}

pub(super) fn maybe_expire_abandoned_persisted(now: u64) {
    // Evictions can happen on a read-only path that does not otherwise write a
    // snapshot. Flush their deferred unlinks before rate-limiting the sweep.
    flush_pending_persisted_deletes();
    let mut observed = LAST_PERSISTED_SWEEP_MS.load(Ordering::Acquire);
    loop {
        if observed != 0 && now.saturating_sub(observed) < PERSISTED_SWEEP_INTERVAL_MS {
            return;
        }
        match LAST_PERSISTED_SWEEP_MS.compare_exchange_weak(
            observed,
            now,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => break,
            Err(actual) => observed = actual,
        }
    }
    expire_abandoned_persisted(now);
}

pub(super) fn load_persisted(session_id: &str) -> Option<CursorConversation> {
    let path = persist_path(session_id)?;
    let bytes = std::fs::read(path).ok()?;
    // Reject an unexpectedly large file before serde or the decoder allocates
    // thousands of untrusted strings. The bound is deliberately above the
    // base64-expanded KV + checkpoint ceilings so valid near-limit snapshots
    // remain recoverable.
    if bytes.len() > MAX_PERSISTED_JSON_BYTES {
        return None;
    }
    let dto: PersistedConversation = serde_json::from_slice(&bytes).ok()?;
    // The filename is derived from the requested session id, but the JSON
    // carries its own owner. Validate both fields before accepting state so a
    // stale/corrupt file can never leak another Claude session's checkpoint or
    // blobs into this continuation.
    if dto.session_id != session_id || dto.conversation_id.trim().is_empty() {
        return None;
    }
    let checkpoint = match dto.checkpoint_b64.as_deref() {
        Some(encoded) => {
            let checkpoint = b64_decode(encoded)?;
            if checkpoint.len() > CURSOR_CHECKPOINT_MAX_BYTES {
                return None;
            }
            Some(checkpoint)
        },
        None => None,
    };
    let mut blobs = HashMap::new();
    // Keep the aggregate while decoding instead of summing every previously
    // decoded value for each entry.  A near-limit snapshot can contain 4,096
    // blobs; repeatedly walking the map would turn restart recovery into an
    // O(n²) scan of tens of GiB even though the final payload is only ~64 MiB.
    let mut total_blob_bytes = 0usize;
    for (k, v) in dto.blobs_b64 {
        let key = b64_decode(&k)?;
        let value = b64_decode(&v)?;
        let existing_len = blobs.get(&key).map(Vec::len).unwrap_or_default();
        let is_new = !blobs.contains_key(&key);
        let next_count = blobs.len() + usize::from(is_new);
        let next_total = total_blob_bytes
            .saturating_sub(existing_len)
            .saturating_add(value.len());
        if next_count > CURSOR_KV_HARD_MAX_BLOBS || next_total > CURSOR_KV_HARD_MAX_BYTES {
            return None;
        }
        blobs.insert(key, value);
        total_blob_bytes = next_total;
    }
    Some(CursorConversation {
        conversation_id: dto.conversation_id,
        checkpoint,
        blobs,
        last_seen: dto.last_seen,
    })
}
