use std::sync::atomic::Ordering;

use super::*;

struct PersistenceEnv {
    dir: tempfile::TempDir,
}

impl PersistenceEnv {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("temporary persistence directory");
        unsafe {
            std::env::set_var("CCP_CURSOR_CONV_DIR", dir.path());
        }
        reset_for_test();
        Self {
            dir,
        }
    }

    fn path(&self) -> &std::path::Path {
        self.dir.path()
    }

    fn block_persistence_at(&self, name: &str) {
        let blocked = self.path().join(name);
        std::fs::write(&blocked, b"block persistence directory").unwrap();
        unsafe {
            std::env::set_var("CCP_CURSOR_CONV_DIR", blocked);
        }
    }
}

impl Drop for PersistenceEnv {
    fn drop(&mut self) {
        unsafe {
            std::env::remove_var("CCP_CURSOR_CONV_DIR");
        }
    }
}

#[test]
fn get_or_create_reuses_conversation_id() {
    let _guard = enable_persistence_for_test();
    reset_for_test();
    let a = get_or_create("sess-1");
    let b = get_or_create("sess-1");
    assert_eq!(a.conversation_id, b.conversation_id);
    assert!(a.checkpoint.is_none());
}

#[test]
fn checkpoint_and_blobs_round_trip() {
    let _guard = enable_persistence_for_test();
    reset_for_test();
    let _ = get_or_create("sess-2");
    save_checkpoint("sess-2", vec![0x0a, 0x02, 0x01, 0x02]);
    let mut blobs = HashMap::new();
    blobs.insert(vec![1, 2, 3], vec![9, 9]);
    merge_blobs("sess-2", &blobs);

    let cont = continuation_for(Some("sess-2"));
    assert!(cont.has_checkpoint);
    assert_eq!(cont.conversation_state, vec![0x0a, 0x02, 0x01, 0x02]);
    assert_eq!(cont.pre_fetched_blobs.len(), 1);
    assert_eq!(cont.pre_fetched_blobs[0].0, vec![1, 2, 3]);
    assert_eq!(cont.pre_fetched_blobs[0].1, vec![9, 9]);
    assert!(cont.conversation_id.is_some());
}

#[test]
fn clear_checkpoint_drops_state_but_keeps_conversation_id() {
    let _guard = enable_persistence_for_test();
    reset_for_test();
    let created = get_or_create("sess-clear");
    save_checkpoint("sess-clear", vec![0x0a, 0x02, 0x01, 0x02]);
    assert!(continuation_for(Some("sess-clear")).has_checkpoint);
    clear_checkpoint("sess-clear");
    let cont = continuation_for(Some("sess-clear"));
    assert!(!cont.has_checkpoint);
    assert!(cont.conversation_state.is_empty());
    assert_eq!(cont.conversation_id.as_deref(), Some(created.conversation_id.as_str()));
}

#[test]
fn continuation_without_session_is_empty() {
    assert!(!continuation_for(None).has_checkpoint);
    assert!(continuation_for(Some("")).conversation_id.is_none());
}

#[test]
fn build_run_request_replays_checkpoint_and_blobs() {
    use crate::providers::cursor::{
        client::build_run_request_with_continuation, model::resolve_cursor_model,
    };

    let _guard = enable_persistence_for_test();
    reset_for_test();
    save_checkpoint("sess-build", vec![0x08, 0x01]);
    let mut blobs = HashMap::new();
    blobs.insert(vec![0xaa], vec![0xbb]);
    merge_blobs("sess-build", &blobs);

    let cont = continuation_for(Some("sess-build"));
    assert!(cont.has_checkpoint);
    let resolved = resolve_cursor_model("fable").unwrap();
    let req = build_run_request_with_continuation(
        "only new user text",
        &resolved,
        &[],
        "req-1",
        None,
        &cont,
        None,
    );
    assert_eq!(req.conversation_id, cont.conversation_id);
    assert_eq!(req.conversation_state.as_deref(), Some(&[0x08, 0x01][..]));
    assert_eq!(req.pre_fetched_blobs.len(), 1);
    assert!(!req.requested_model.as_ref().unwrap().parameters.is_empty());
}

#[test]
fn checkpoint_reloads_from_disk_after_memory_drop() {
    let _guard = enable_persistence_for_test();
    let _env = PersistenceEnv::new();
    save_checkpoint("sess-persist", vec![0x0a, 0x03]);
    drop_unpinned_in_memory_for_test();
    let cont = continuation_for(Some("sess-persist"));
    assert!(cont.has_checkpoint, "checkpoint must reload from disk");
    assert_eq!(cont.conversation_state, vec![0x0a, 0x03]);
}

#[test]
fn expired_in_memory_binding_is_not_resurrected_from_disk_snapshot() {
    let _guard = enable_persistence_for_test();
    let _env = PersistenceEnv::new();

    let session = "sess-expired-memory-authoritative";
    let original = get_or_create(session);
    save_checkpoint(session, vec![0xde, 0xad]);
    let path = persist_path(session).expect("path");
    assert!(path.exists());

    // Leave a recent JSON snapshot in place while making the resident
    // binding idle.  `get_or_create` must create a fresh conversation;
    // loading the old file here would resurrect the expired checkpoint.
    {
        let mut store = store_lock();
        let entry = store.map.get_mut(session).expect("resident binding");
        entry.last_seen = 1;
    }
    let replacement = get_or_create(session);
    assert_ne!(replacement.conversation_id, original.conversation_id);
    assert!(replacement.checkpoint.is_none());

    // The replacement is what survives a simulated process restart.
    drop_unpinned_in_memory_for_test();
    let recovered = continuation_for(Some(session));
    assert_eq!(recovered.conversation_id.as_deref(), Some(replacement.conversation_id.as_str()));
    assert!(!recovered.has_checkpoint);
}

#[test]
fn persisted_snapshot_owner_must_match_requested_session() {
    let _guard = enable_persistence_for_test();
    let _env = PersistenceEnv::new();

    let requested = "sess-owner-requested";
    let path = persist_path(requested).expect("path");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(
        &path,
        serde_json::to_vec(&PersistedConversation {
            session_id: "sess-other".into(),
            conversation_id: uuid::Uuid::new_v4().to_string(),
            checkpoint_b64: Some(b64_encode(b"private")),
            blobs_b64: Vec::new(),
            last_seen: now_millis(),
        })
        .unwrap(),
    )
    .unwrap();
    assert!(
        load_persisted(requested).is_none(),
        "a deterministic filename is not sufficient ownership proof"
    );
}

#[test]
fn persisted_snapshot_rejects_kv_hard_limit_before_replay() {
    let _guard = enable_persistence_for_test();
    let _env = PersistenceEnv::new();

    let requested = "sess-persist-limit";
    let path = persist_path(requested).expect("path");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let blobs_b64 = (0..=CURSOR_KV_HARD_MAX_BLOBS)
        .map(|index| (b64_encode(&(index as u32).to_be_bytes()), b64_encode(b"blob")))
        .collect();
    std::fs::write(
        &path,
        serde_json::to_vec(&PersistedConversation {
            session_id: requested.into(),
            conversation_id: uuid::Uuid::new_v4().to_string(),
            checkpoint_b64: None,
            blobs_b64,
            last_seen: now_millis(),
        })
        .unwrap(),
    )
    .unwrap();
    assert!(
        load_persisted(requested).is_none(),
        "a snapshot beyond Cursor's hard blob count must not be replayed"
    );
}

#[test]
fn reset_overwrites_poisoned_binding_instead_of_only_deleting() {
    let _guard = enable_persistence_for_test();
    let _env = PersistenceEnv::new();
    save_checkpoint("sess-reset", vec![0xaa]);
    merge_blobs("sess-reset", &HashMap::from([(vec![0x01], vec![0x02])]));
    let original = continuation_for(Some("sess-reset")).conversation_id.clone();
    reset("sess-reset");
    drop_unpinned_in_memory_for_test();
    let recovered = continuation_for(Some("sess-reset"));
    assert_ne!(recovered.conversation_id, original);
    assert!(!recovered.has_checkpoint);
    assert!(recovered.pre_fetched_blobs.is_empty());
}

#[test]
fn continuation_rotates_oversized_store_even_with_referenced_blobs() {
    let _guard = enable_persistence_for_test();
    reset_for_test();
    let session = "sess-kv-gc";
    let original = get_or_create(session).conversation_id;
    let referenced = vec![0x7a, 0x7b, 0x7c, 0x7d];
    {
        let mut store = store_lock();
        let entry = store.map.get_mut(session).expect("conversation");
        entry.checkpoint = Some(referenced.clone());
        for index in 0..CURSOR_KV_SOFT_MAX_BLOBS {
            let id = (index as u32).to_be_bytes().to_vec();
            entry.blobs.insert(id, vec![0xaa]);
        }
        entry.blobs.insert(referenced.clone(), vec![0xbb]);
    }

    let continuation = continuation_for(Some(session));
    assert_ne!(continuation.conversation_id.as_deref(), Some(original.as_str()));
    assert!(continuation.pre_fetched_blobs.is_empty());
    assert!(!continuation.has_checkpoint);
}

#[test]
fn oversized_store_rotation_does_not_replay_nested_blob_payloads() {
    let _guard = enable_persistence_for_test();
    reset_for_test();
    let session = "sess-kv-nested-gc";
    let original = get_or_create(session).conversation_id;
    let root = b"root-blob-id-0000000000000001".to_vec();
    let child = b"child-blob-id-0000000000000002".to_vec();
    {
        let mut store = store_lock();
        let entry = store.map.get_mut(session).expect("conversation");
        entry.checkpoint = Some(root.clone());
        entry.blobs.insert(root.clone(), child.clone());
        entry.blobs.insert(child.clone(), vec![0xbb]);
        for index in 0..(CURSOR_KV_SOFT_MAX_BLOBS - 2) {
            let id = format!("stale-{index:04}").into_bytes();
            entry.blobs.insert(id, vec![0xaa]);
        }
    }

    let continuation = continuation_for(Some(session));
    assert_ne!(continuation.conversation_id.as_deref(), Some(original.as_str()));
    assert!(continuation.pre_fetched_blobs.is_empty());
    assert!(!continuation.has_checkpoint);
}

#[test]
fn continuation_rotates_when_oversized_checkpoint_has_no_known_references() {
    let _guard = enable_persistence_for_test();
    reset_for_test();
    let session = "sess-kv-rotate";
    let original = get_or_create(session).conversation_id;
    {
        let mut store = store_lock();
        let entry = store.map.get_mut(session).expect("conversation");
        entry.checkpoint = Some(vec![0xff, 0xfe, 0xfd]);
        for index in 0..CURSOR_KV_SOFT_MAX_BLOBS {
            let id = (index as u32).to_be_bytes().to_vec();
            entry.blobs.insert(id, vec![0xaa]);
        }
    }

    let continuation = continuation_for(Some(session));
    assert_ne!(continuation.conversation_id.as_deref(), Some(original.as_str()));
    assert!(!continuation.has_checkpoint);
    assert!(continuation.conversation_state.is_empty());
    assert!(continuation.pre_fetched_blobs.is_empty());
}

#[cfg(unix)]
#[test]
fn persisted_conversation_files_are_owner_only() {
    use std::os::unix::fs::PermissionsExt;
    let _guard = enable_persistence_for_test();
    let env = PersistenceEnv::new();
    save_checkpoint("sess-mode", vec![0x01]);
    let meta = std::fs::metadata(env.path()).unwrap();
    assert_eq!(meta.permissions().mode() & 0o777, 0o700);
    let file = std::fs::read_dir(env.path())
        .unwrap()
        .find_map(|e| {
            let e = e.ok()?;
            let name = e.file_name();
            name.to_str()?.ends_with(".json").then_some(e.path())
        })
        .expect("persisted json");
    let file_mode = std::fs::metadata(file).unwrap().permissions().mode() & 0o777;
    assert_eq!(file_mode, 0o600);
}

#[test]
fn deferred_eviction_delete_does_not_remove_reloaded_binding() {
    let _guard = enable_persistence_for_test();
    let _env = PersistenceEnv::new();

    let session = "sess-deferred-delete";
    let original = get_or_create(session);
    let path = persist_path(session).expect("path");
    assert!(path.exists());

    // Simulate an eviction that queues its unlink, then a concurrent
    // request reloading the same on-disk binding before the queue drains.
    let removed = {
        let mut store = store_lock();
        let removed = store.map.remove(session).expect("binding");
        store.order.retain(|item| item != session);
        removed
    };
    queue_persisted_delete(session, Some(&removed));
    let reloaded = load_persisted(session).expect("reload");
    assert_eq!(reloaded.conversation_id, original.conversation_id);
    {
        let mut store = store_lock();
        store.order.push_back(session.to_string());
        store.map.insert(session.to_string(), reloaded);
    }
    flush_pending_persisted_deletes();
    assert!(path.exists(), "a reloaded binding must not lose its persistence file");

    // If the session is rebound before the deferred unlink drains and the
    // replacement has already persisted, the newer file must survive. A
    // delete keyed only by session id would erase this replacement.
    let replacement = CursorConversation {
        conversation_id: uuid::Uuid::new_v4().to_string(),
        checkpoint: None,
        blobs: HashMap::new(),
        last_seen: now_millis(),
    };
    let removed = {
        let mut store = store_lock();
        let removed = store.map.remove(session).expect("binding");
        store.order.retain(|item| item != session);
        removed
    };
    queue_persisted_delete(session, Some(&removed));
    {
        let mut store = store_lock();
        store.order.push_back(session.to_string());
        store.map.insert(session.to_string(), replacement.clone());
    }
    std::fs::write(
        &path,
        serde_json::to_vec(&PersistedConversation {
            session_id: session.to_string(),
            conversation_id: replacement.conversation_id.clone(),
            checkpoint_b64: None,
            blobs_b64: Vec::new(),
            last_seen: replacement.last_seen,
        })
        .unwrap(),
    )
    .unwrap();
    flush_pending_persisted_deletes();
    assert!(path.exists(), "a replacement snapshot already on disk must not be removed");
    let persisted: PersistedConversation =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(persisted.conversation_id, replacement.conversation_id);

    // Conversely, if the queued file still belongs to the evicted
    // binding, a different replacement must not inherit it. The flush
    // removes the old file; the replacement can then be persisted on the
    // deterministic path without a stale checkpoint race.
    let replacement2 = CursorConversation {
        conversation_id: uuid::Uuid::new_v4().to_string(),
        checkpoint: None,
        blobs: HashMap::new(),
        last_seen: now_millis(),
    };
    let removed = {
        let mut store = store_lock();
        let removed = store.map.remove(session).expect("replacement binding");
        store.order.retain(|item| item != session);
        removed
    };
    queue_persisted_delete(session, Some(&removed));
    {
        let mut store = store_lock();
        store.order.push_back(session.to_string());
        store.map.insert(session.to_string(), replacement2.clone());
    }
    flush_pending_persisted_deletes();
    assert!(!path.exists(), "a rebound binding must not retain an evicted snapshot");
    persist_conversation(session).expect("persist replacement");
    let persisted: PersistedConversation =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(persisted.conversation_id, replacement2.conversation_id);

    // Once the replacement is actually absent, the deferred delete is
    // allowed to remove its persisted file as well.
    let removed = {
        let mut store = store_lock();
        let removed = store.map.remove(session).expect("replacement binding");
        store.order.retain(|item| item != session);
        removed
    };
    queue_persisted_delete(session, Some(&removed));
    flush_pending_persisted_deletes();
    assert!(!path.exists(), "unbound eviction should unlink the file");

    // Disk-only expiry uses `None` metadata; it must not be treated as a
    // matching empty binding and left behind indefinitely.
    std::fs::write(
        &path,
        serde_json::to_vec(&PersistedConversation {
            session_id: session.to_string(),
            conversation_id: uuid::Uuid::new_v4().to_string(),
            checkpoint_b64: None,
            blobs_b64: Vec::new(),
            last_seen: 1,
        })
        .unwrap(),
    )
    .unwrap();
    queue_persisted_delete(session, None);
    flush_pending_persisted_deletes();
    assert!(!path.exists(), "pending disk-only expiry must unlink the file");
}

#[test]
fn persisted_sweep_preserves_a_recent_in_memory_binding() {
    let _guard = enable_persistence_for_test();
    let _env = PersistenceEnv::new();

    let session = "sess-live-sweep";
    let _ = get_or_create(session);
    let path = persist_path(session).expect("path");
    let mut dto: PersistedConversation =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    dto.last_seen = 1;
    std::fs::write(&path, serde_json::to_vec(&dto).unwrap()).unwrap();

    // The disk copy looks abandoned, but the in-memory binding was just
    // touched. The sweep must leave it for the next snapshot write.
    expire_abandoned_persisted(now_millis());
    assert!(path.exists(), "sweep must not delete a recent in-memory conversation");
}

#[test]
fn expire_abandoned_disk_conversations_ignores_memory_map() {
    let _guard = enable_persistence_for_test();
    let _env = PersistenceEnv::new();
    save_checkpoint("sess-stale-disk", vec![0x02]);
    let path = persist_path("sess-stale-disk").expect("path");
    let mut dto: PersistedConversation =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    dto.last_seen = 1;
    std::fs::write(&path, serde_json::to_vec(&dto).unwrap()).unwrap();
    drop_unpinned_in_memory_for_test();
    expire_abandoned_persisted(now_millis());
    assert!(!path.exists(), "TTL must delete abandoned files from previous processes");
}

#[test]
fn persisted_conversation_sweep_is_not_run_for_every_request() {
    let _guard = enable_persistence_for_test();
    let _env = PersistenceEnv::new();

    let _ = get_or_create("sweep-a");
    let _ = get_or_create("sweep-b");

    assert_eq!(
        PERSISTED_SWEEP_RUNS.load(Ordering::Relaxed),
        1,
        "directory-wide cleanup must be rate-limited off the request hot path"
    );
}

#[test]
fn pinned_live_conversation_survives_idle_eviction() {
    let _guard = enable_persistence_for_test();
    reset_for_test();
    let original = get_or_create("sess-pinned");
    let lease = pin("sess-pinned", &original.conversation_id).expect("current binding must pin");
    {
        let mut store = store_lock();
        store
            .map
            .get_mut("sess-pinned")
            .expect("pinned entry")
            .last_seen = 1;
    }

    let _ = get_or_create("sess-other");

    assert_eq!(
        get("sess-pinned")
            .expect("active live binding must not expire")
            .conversation_id,
        original.conversation_id
    );
    drop(lease);
}

#[test]
fn checkpoint_save_rejects_a_rebound_conversation() {
    let _guard = enable_persistence_for_test();
    reset_for_test();
    let original = get_or_create("sess-rebound");
    reset("sess-rebound");

    assert_eq!(
        save_checkpoint_if_current("sess-rebound", &original.conversation_id, vec![0x08, 0x01],),
        ConditionalPersist::StaleBinding,
        "an old driver must not attach its checkpoint to a replacement conversation"
    );
    assert!(
        !continuation_for(Some("sess-rebound")).has_checkpoint,
        "the replacement binding must remain clean"
    );
}

#[test]
fn conditional_checkpoint_save_reports_disk_failure() {
    let _guard = enable_persistence_for_test();
    let env = PersistenceEnv::new();
    env.block_persistence_at("not-a-directory");
    let created = get_or_create("sess-disk-failure");

    assert!(
        matches!(
            save_checkpoint_if_current("sess-disk-failure", &created.conversation_id, vec![
                0x08, 0x01
            ],),
            ConditionalPersist::Failed(_)
        ),
        "a failed atomic write must not be reported as durable success"
    );
    assert!(
        !continuation_for(Some("sess-disk-failure")).has_checkpoint,
        "a failed checkpoint write must roll back memory so later turns cannot continue from \
         state that never reached disk"
    );

    assert!(matches!(
        merge_blobs_if_current(
            "sess-disk-failure",
            &created.conversation_id,
            &HashMap::from([(vec![0x01], vec![0x02])]),
        ),
        ConditionalPersist::Failed(_)
    ));
    assert!(
        continuation_for(Some("sess-disk-failure"))
            .pre_fetched_blobs
            .is_empty(),
        "failed blob writes must roll back memory"
    );
}

#[test]
fn conditional_clear_rolls_back_memory_when_disk_write_fails() {
    let _guard = enable_persistence_for_test();
    let env = PersistenceEnv::new();
    save_checkpoint("sess-clear-failure", vec![0x0a, 0x01]);
    let binding = continuation_for(Some("sess-clear-failure"))
        .conversation_id
        .expect("binding");

    // Break the persistence directory only after the checkpoint exists.
    env.block_persistence_at("blocked");

    assert!(matches!(
        clear_checkpoint_if_current("sess-clear-failure", &binding),
        ConditionalPersist::Failed(_)
    ));
    assert!(
        continuation_for(Some("sess-clear-failure")).has_checkpoint,
        "a failed clear must keep the durable checkpoint visible in memory"
    );
}

#[test]
fn serialized_writer_persists_the_latest_checkpoint() {
    let _guard = enable_persistence_for_test();
    let _env = PersistenceEnv::new();

    let session = "sess-persist-order";
    let _ = get_or_create(session);
    save_checkpoint(session, vec![0x01]);
    // Simulate a newer in-memory mutation arriving before a serialized writer
    // re-reads the binding under PERSIST_WRITE_LOCK.
    {
        let mut store = store_lock();
        store
            .map
            .get_mut(session)
            .expect("checkpoint binding")
            .checkpoint = Some(vec![0x02]);
    }
    persist_conversation(session).expect("serialized write is harmless");

    drop_unpinned_in_memory_for_test();
    let recovered = continuation_for(Some(session));
    assert_eq!(recovered.conversation_state, vec![0x02]);
}

#[test]
fn conditional_stale_binding_cannot_overwrite_rotated_disk_state() {
    let _guard = enable_persistence_for_test();
    let _env = PersistenceEnv::new();

    let session = "sess-persist-rotation-order";
    let original = get_or_create(session);
    save_checkpoint(session, vec![0x03]);
    reset(session);
    assert!(matches!(
        persist_conversation_if_current(session, &original.conversation_id),
        Ok(false)
    ));

    drop_unpinned_in_memory_for_test();
    let recovered = continuation_for(Some(session));
    assert_ne!(recovered.conversation_id.as_deref(), Some(original.conversation_id.as_str()));
    assert!(!recovered.has_checkpoint);
}

/// Guard that restores the ambient total-budget setting for other tests.
struct TotalBudgetEnv;

impl TotalBudgetEnv {
    fn set(bytes: u64) -> Self {
        unsafe {
            std::env::set_var(STORE_MAX_TOTAL_BYTES_ENV, bytes.to_string());
        }
        Self
    }
}

impl Drop for TotalBudgetEnv {
    fn drop(&mut self) {
        unsafe {
            std::env::remove_var(STORE_MAX_TOTAL_BYTES_ENV);
        }
    }
}

fn seed_sized_conversation(session_id: &str, payload_bytes: usize) {
    let _ = get_or_create(session_id);
    let mut blobs = HashMap::new();
    blobs.insert(session_id.as_bytes().to_vec(), vec![0x5a; payload_bytes]);
    merge_blobs(session_id, &blobs);
}

#[test]
fn resident_total_stays_within_the_configured_budget() {
    let _guard = enable_persistence_for_test();
    let _budget = TotalBudgetEnv::set(300);
    reset_for_test();

    for index in 0..8 {
        seed_sized_conversation(&format!("sess-budget-{index}"), 100);
    }

    let store = store_lock();
    assert!(
        store_resident_bytes(&store) <= 300,
        "resident total {} must not exceed the budget",
        store_resident_bytes(&store)
    );
}

#[test]
fn total_budget_eviction_drops_least_recently_used_first() {
    let _guard = enable_persistence_for_test();
    let _budget = TotalBudgetEnv::set(250);
    reset_for_test();

    seed_sized_conversation("sess-lru-cold", 100);
    seed_sized_conversation("sess-lru-warm", 100);
    // Recency is `last_seen`, and seeding within one millisecond cannot separate
    // these two. Age the cold entry explicitly.
    {
        let mut store = store_lock();
        store
            .map
            .get_mut("sess-lru-cold")
            .expect("seeded entry")
            .last_seen = 1;
    }

    seed_sized_conversation("sess-lru-new", 100);

    let store = store_lock();
    assert!(store.map.contains_key("sess-lru-new"), "newest must survive");
    assert!(!store.map.contains_key("sess-lru-cold"), "coldest binding must be evicted first");
    assert!(store.map.contains_key("sess-lru-warm"), "warmer binding must survive");
}

#[test]
fn total_budget_eviction_keeps_a_pinned_live_binding() {
    let _guard = enable_persistence_for_test();
    let _budget = TotalBudgetEnv::set(150);
    reset_for_test();

    seed_sized_conversation("sess-pin-budget", 100);
    let pinned = get("sess-pin-budget").expect("seeded binding");
    let lease = pin("sess-pin-budget", &pinned.conversation_id).expect("current binding must pin");

    for index in 0..4 {
        seed_sized_conversation(&format!("sess-pressure-{index}"), 100);
    }

    assert_eq!(
        get("sess-pin-budget")
            .expect("pinned binding must outlive budget pressure")
            .conversation_id,
        pinned.conversation_id
    );
    drop(lease);
}

#[test]
fn total_budget_eviction_never_drops_the_session_being_touched() {
    let _guard = enable_persistence_for_test();
    // A single entry already exceeds this budget.
    let _budget = TotalBudgetEnv::set(10);
    reset_for_test();

    seed_sized_conversation("sess-self", 100);

    let store = store_lock();
    assert!(
        store.map.contains_key("sess-self"),
        "the caller's own working set must survive an unsatisfiable budget"
    );
}

#[test]
fn total_budget_eviction_removes_the_persisted_snapshot() {
    let _guard = enable_persistence_for_test();
    let env = PersistenceEnv::new();
    let _budget = TotalBudgetEnv::set(150);

    seed_sized_conversation("sess-disk-evicted", 100);
    assert!(persist_path("sess-disk-evicted").is_some_and(|path| path.exists()));

    seed_sized_conversation("sess-disk-keeper", 100);
    flush_pending_persisted_deletes();

    assert!(
        !persist_path("sess-disk-evicted").is_some_and(|path| path.exists()),
        "evicted binding must not leave its snapshot on disk"
    );
    let _ = env.path();
}

#[test]
fn soft_byte_ceiling_leaves_room_for_concurrent_bindings() {
    // Rotating only near Cursor's ~64 MiB per-conversation ceiling lets a few long
    // sessions exhaust the process. The soft line must stay far enough below the
    // default budget that ordinary concurrency fits without eviction churn.
    assert!(
        CURSOR_KV_SOFT_MAX_BYTES as u64 * 8 <= DEFAULT_STORE_MAX_TOTAL_BYTES,
        "soft per-entry ceiling must leave room for several resident bindings"
    );
}

#[test]
fn last_lease_release_evicts_over_budget_idle_bindings_without_another_request() {
    let _guard = enable_persistence_for_test();
    let _env = PersistenceEnv::new();
    let _budget = TotalBudgetEnv::set(150);
    seed_sized_conversation("release-a", 100);
    let a = get("release-a").unwrap();
    let lease_a = pin("release-a", &a.conversation_id).unwrap();
    let second_a = pin("release-a", &a.conversation_id).unwrap();
    seed_sized_conversation("release-b", 100);
    let b = get("release-b").unwrap();
    let lease_b = pin("release-b", &b.conversation_id).unwrap();
    assert_eq!(store_resident_bytes(&store_lock()), 200);
    drop(lease_a);
    assert_eq!(store_resident_bytes(&store_lock()), 200);
    drop(second_a);
    assert!(store_resident_bytes(&store_lock()) <= 150);
    assert!(!persist_path("release-a").unwrap().exists());
    assert!(store_lock().map.contains_key("release-b"));
    drop(lease_b);
    assert!(store_lock().pins.is_empty());
}

#[test]
fn disabled_by_default_never_retains_or_reloads_conversation_payloads() {
    let _guard = enable_persistence_for_test();
    let _env = PersistenceEnv::new();
    let old = get_or_create("old-persisted-session");
    save_checkpoint("old-persisted-session", vec![7; 1024]);
    let path = persist_path("old-persisted-session").unwrap();
    let new_path = persist_path("new-session").unwrap();
    let original_file = std::fs::read(&path).unwrap();
    TEST_PERSISTENCE_ENABLED.store(false, Ordering::Relaxed);
    assert!(!crate::config::cursor_conversation_persistence_enabled());
    reset_for_test();
    // Parallel live-driver fixtures may still own pinned entries. Disabled
    // retention must add no entries or payloads to that pre-existing state.
    let baseline = {
        let store = store_lock();
        (store.map.len(), store.order.len(), store.pins.len(), store_resident_bytes(&store))
    };
    for session in ["old-persisted-session", "new-session"] {
        let first = continuation_for(Some(session));
        assert!(!first.has_checkpoint);
        assert!(first.conversation_state.is_empty());
        assert!(first.pre_fetched_blobs.is_empty());
        let id = first.conversation_id.unwrap();
        assert_ne!(id, old.conversation_id);
        let lease = pin(session, &id).expect("active Run can still proceed");
        save_checkpoint(session, vec![1; 1024]);
        let blobs = HashMap::from([(vec![1], vec![2; 1024])]);
        merge_blobs(session, &blobs);
        assert_eq!(
            save_checkpoint_if_current(session, &id, vec![3; 1024]),
            ConditionalPersist::Saved
        );
        assert_eq!(merge_blobs_if_current(session, &id, &blobs), ConditionalPersist::Saved);
        assert_eq!(clear_checkpoint_if_current(session, &id), ConditionalPersist::Saved);
        clear_checkpoint(session);
        reset(session);
        drop(lease);
        assert!(get(session).is_none());
        assert_ne!(continuation_for(Some(session)).conversation_id.as_deref(), Some(id.as_str()));
    }
    let store = store_lock();
    assert!(store.map.len() <= baseline.0);
    assert!(store.order.len() <= baseline.1);
    assert!(store.pins.len() <= baseline.2);
    assert!(store_resident_bytes(&store) <= baseline.3);
    for session in ["old-persisted-session", "new-session"] {
        assert!(!store.map.contains_key(session));
        assert!(!store.pins.contains_key(session));
    }
    drop(store);
    assert_eq!(std::fs::read(path).unwrap(), original_file);
    assert!(!new_path.exists());
}
