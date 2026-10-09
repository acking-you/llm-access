//! Versioned snapshots, serialized without holding a mutex across database I/O.
//! The first request awaits restore; a failed restore is retried, never
//! ignored.
use llm_access_codex::request::CodexIdentityCacheSnapshot;
use llm_access_core::store::{CodexSessionSnapshot, CodexSessionSnapshotKind, ControlStore};

use super::*;

#[derive(Debug, Default, Clone, Serialize)]
pub(super) struct PersistenceStatus {
    restored_at_ms: Option<i64>,
    restored_bindings: usize,
    last_saved_at_ms: Option<i64>,
    saved_bindings: usize,
    last_error: Option<&'static str>,
}

#[cfg(test)]
mod tests {
    use super::{
        super::tests::{input, route},
        *,
    };

    #[test]
    fn restart_preserves_derived_sessions_cache_partitions_and_reference_ids() {
        let sessions = CodexSessionCapacity::default();
        let keys: &[(&[&str], bool)] = &[
            (&["derived-session", "caller-root-hash"], true),
            (&["account-cache", "account-a", "key-a", "guardian:parent"], false),
            (&["account-node", "account-a", "key-a", "turn-a"], false),
        ];
        let ids: Vec<_> = keys
            .iter()
            .map(|(key, derived)| {
                sessions
                    .identities
                    .scope()
                    .resolve(key, *derived)
                    .expect("UUID")
            })
            .collect();
        let now = Instant::now();
        let wall = 2_000_000_000_000;
        let snapshot = sessions
            .snapshots(now, wall)
            .expect("snapshot without capacity bindings");
        let restored = CodexSessionCapacity::default();
        assert_eq!(
            restored
                .restore_snapshots(snapshot, now, wall)
                .expect("restore"),
            0
        );
        for ((key, derived), original) in keys.iter().zip(ids) {
            assert_eq!(
                restored
                    .identities
                    .scope()
                    .resolve(key, *derived)
                    .expect("UUID"),
                original
            );
        }
    }

    #[test]
    fn sent_legacy_family_survives_restart_and_cache_eviction_while_new_children_use_v7() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let now = Instant::now();
        let lease = sessions
            .reserve(&route, &input("root"), now)
            .expect("admit")
            .expect("root");
        lease.mark_sent(now);
        drop(lease);
        let wall = 2_000_000_000_000;
        let mut snapshots = sessions.snapshots(now, wall).expect("snapshot");
        // Simulate a pre-migration account snapshot: it had no identity-cache row.
        snapshots.retain(|snapshot| snapshot.kind == CodexSessionSnapshotKind::Account);
        let old = "123e4567-e89b-52d3-a456-426614174000";
        snapshots[0].state["bindings"][0]["assignment"]["session_id"] = old.into();
        snapshots[0].state["bindings"][0]["assignment"]["thread_id"] = old.into();
        snapshots[0].state["roots"][0]["id"] = old.into();
        snapshots[0].state["roots"][0]["thread_id"] = old.into();
        let restored = Arc::new(CodexSessionCapacity::default());
        restored
            .identities
            .configure(llm_access_codex::request::CodexIdentityCacheConfig {
                max_entries: 0,
                ..Default::default()
            });
        restored
            .restore_snapshots(snapshots, now, wall)
            .expect("old snapshot");
        let root = restored
            .reserve(&route, &input("root"), now)
            .expect("admit")
            .expect("reuse root");
        assert_eq!(root.assignment.session_id, old);
        assert_eq!(root.assignment.thread_id, old);
        let child = SessionInput {
            root: "root".into(),
            parent: Some("root".into()),
            ..input("child")
        };
        let lease = restored
            .reserve(&route, &child, now)
            .expect("admit")
            .expect("child");
        assert_eq!(lease.assignment.session_id, old);
        assert_eq!(lease.assignment.parent_thread_id.as_deref(), Some(old));
        assert_eq!(
            uuid::Uuid::parse_str(&lease.assignment.thread_id)
                .expect("UUID")
                .get_version_num(),
            7
        );
        assert_eq!(restored.identities.diagnostics()["entries"], 0);
        let mut ids = restored.identities.scope();
        restored
            .seed_bound_identity_nodes(&mut ids, &route.rpm_identity, &input("fork"), Some("root"))
            .expect("seed fork source");
        assert_eq!(
            ids.account_node(&route.rpm_identity, "key-a", "root")
                .expect("fork source UUID"),
            old
        );
    }

    #[test]
    fn restart_preserves_wire_ids_response_owners_and_rotation_progress() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let now = Instant::now();
        let root = sessions
            .reserve(&route, &input("root"), now)
            .expect("admit")
            .expect("root");
        root.mark_sent(now);
        let child = sessions
            .reserve(&route, &input("child"), now)
            .expect("admit")
            .expect("child");
        child.mark_sent(now);
        child.remember_response(&serde_json::json!({"response":{"id":"resp-child"}}));
        let later = now + Duration::from_secs(7261);
        let next = sessions
            .reserve(&route, &input("next"), later)
            .expect("admit")
            .expect("next");
        next.mark_sent(later);
        assert!(next.rotation.is_some());
        let wall = 2_000_000_000_000;
        let saved = sessions.snapshots(later, wall).expect("snapshot");
        let restored = Arc::new(CodexSessionCapacity::default());
        assert_eq!(
            restored
                .restore_snapshots(saved, later, wall)
                .expect("restore"),
            3
        );
        let resumed = restored
            .reserve(&route, &input("child"), later)
            .expect("admit")
            .expect("reuse");
        assert_eq!(resumed.assignment, child.assignment);
        let continuation = SessionInput {
            continuation: true,
            previous_response_id: Some("resp-child".into()),
            ..input("child")
        };
        assert_eq!(restored.continuation_identity(&continuation), Some(route.rpm_identity.clone()));
        let state = restored.snapshot(&route.rpm_identity, route.session_capacity, later);
        assert_eq!(state.draining_roots, 1);
        assert_eq!(state.in_flight, 1, "only resumed request owns a lease after restart");
        assert_eq!(
            restored.accounts.lock()[&route.rpm_identity].last_rotation_started,
            Some(later)
        );
    }

    #[test]
    fn snapshots_drop_unsent_reservations_and_restore_is_atomic() {
        let sessions = Arc::new(CodexSessionCapacity::default());
        let route = route();
        let now = Instant::now();
        let sent = sessions
            .reserve(&route, &input("sent"), now)
            .expect("admit")
            .expect("sent");
        sent.mark_sent(now);
        let _unsent = sessions
            .reserve(&route, &input("unsent"), now)
            .expect("admit")
            .expect("unsent");
        let wall = 2_000_000_000_000;
        let mut snapshot = sessions.snapshots(now, wall).expect("snapshot");
        assert_eq!(
            snapshot[0].state["bindings"]
                .as_array()
                .expect("bindings")
                .len(),
            1
        );
        snapshot.push(CodexSessionSnapshot {
            kind: Default::default(),
            account_identity: "bad".into(),
            state: serde_json::json!({"version":99}),
            updated_at_ms: wall,
        });
        let restored = CodexSessionCapacity::default();
        assert!(restored.restore_snapshots(snapshot, now, wall).is_err());
        assert!(restored.accounts.lock().is_empty());
    }
}

#[derive(Serialize, Deserialize)]
struct PersistedBinding {
    key: BindingKey,
    assignment: SessionAssignment,
    last_seen_ms: i64,
    responses: Vec<(String, i64)>,
}

#[derive(Serialize, Deserialize)]
struct PersistedRoot {
    id: String,
    owner: String,
    thread_id: Option<String>,
    last_seen_ms: i64,
    created_at_ms: i64,
    draining_since_ms: Option<i64>,
}

#[derive(Serialize, Deserialize)]
struct PersistedAccount {
    version: u32,
    bindings: Vec<PersistedBinding>,
    roots: Vec<PersistedRoot>,
    new_children_ms: Vec<i64>,
    last_rotation_started_ms: Option<i64>,
}

fn wall_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

fn timestamp(instant: Instant, now: Instant, wall: i64) -> i64 {
    wall.saturating_sub(duration_ms(now.saturating_duration_since(instant)) as i64)
}

fn instant(timestamp: i64, now: Instant, wall: i64) -> anyhow::Result<Instant> {
    now.checked_sub(Duration::from_millis(wall.saturating_sub(timestamp).max(0) as u64))
        .ok_or_else(|| anyhow::anyhow!("invalid session snapshot timestamp"))
}

impl CodexSessionCapacity {
    pub async fn restore(&self, store: &dyn ControlStore) -> anyhow::Result<()> {
        let result = self
            .restored
            .get_or_try_init(|| async {
                let snapshots = store.load_codex_session_snapshots().await?;
                Self::import_identity_aliases(store, &snapshots).await?;
                let bindings = self.restore_snapshots(snapshots, Instant::now(), wall_ms())?;
                let mut status = self.persistence.lock();
                status.restored_at_ms = Some(wall_ms());
                status.restored_bindings = bindings;
                status.last_error = None;
                Ok::<(), anyhow::Error>(())
            })
            .await;
        if result.is_err() {
            self.persistence.lock().last_error = Some("restore_failed");
        }
        result.map(|_| ())
    }

    pub fn persistence_status(&self) -> serde_json::Value {
        let mut status = serde_json::to_value(self.persistence.lock().clone())
            .expect("session persistence status");
        status["identity_cache"] = self.identities.diagnostics();
        status
    }

    async fn import_identity_aliases(
        store: &dyn ControlStore,
        snapshots: &[CodexSessionSnapshot],
    ) -> anyhow::Result<()> {
        use llm_access_codex::request::codex_account_node_alias;
        let mut aliases = std::collections::BTreeMap::new();
        let mut admitted = std::collections::BTreeMap::new();
        for snapshot in snapshots {
            if snapshot.kind == CodexSessionSnapshotKind::IdentityCache {
                let cache: CodexIdentityCacheSnapshot =
                    serde_json::from_value(snapshot.state.clone())?;
                for alias in cache.aliases()? {
                    aliases.insert(alias.fingerprint.clone(), alias);
                }
            } else {
                let account: PersistedAccount = serde_json::from_value(snapshot.state.clone())?;
                anyhow::ensure!(account.version == 1, "unsupported Codex session snapshot version");
                for binding in account.bindings {
                    let alias = codex_account_node_alias(
                        &snapshot.account_identity,
                        &binding.key.1,
                        &binding.key.2,
                        &binding.assignment.thread_id,
                    )?;
                    if let Some(old) = admitted.insert(alias.fingerprint.clone(), alias.clone()) {
                        anyhow::ensure!(old == alias, "conflicting admitted Codex identities");
                    }
                }
            }
        }
        // Already exposed bindings take precedence over an evicted/reallocated
        // legacy cache row. Backfill before admitting any new requests.
        aliases.extend(admitted.clone());
        let aliases = aliases.into_values().collect::<Vec<_>>();
        for batch in aliases.chunks(llm_access_codex::request::MAX_REQUEST_IDENTITY_REFERENCES) {
            let canonical_rows = store.resolve_codex_identity_aliases(batch).await?;
            let mut expected: HashSet<_> = batch
                .iter()
                .map(|alias| alias.fingerprint.as_str())
                .collect();
            anyhow::ensure!(
                canonical_rows.len() == expected.len(),
                "incomplete Codex identity import"
            );
            for canonical in canonical_rows {
                anyhow::ensure!(
                    expected.remove(canonical.fingerprint.as_str()),
                    "invalid Codex identity import fingerprint"
                );
                uuid::Uuid::parse_str(&canonical.id)?;
                if let Some(expected) = admitted.get(&canonical.fingerprint) {
                    anyhow::ensure!(
                        *expected == canonical,
                        "Codex identity ledger conflicts with an admitted binding"
                    );
                }
            }
        }
        Ok(())
    }

    fn restore_snapshots(
        &self,
        snapshots: Vec<CodexSessionSnapshot>,
        now: Instant,
        wall: i64,
    ) -> anyhow::Result<usize> {
        let mut restored = HashMap::new();
        let mut count = 0;
        let mut identities: Option<CodexIdentityCacheSnapshot> = None;
        for snapshot in snapshots {
            if snapshot.kind == CodexSessionSnapshotKind::IdentityCache {
                anyhow::ensure!(
                    snapshot.account_identity.is_empty() && identities.is_none(),
                    "invalid Codex identity snapshot row"
                );
                identities = Some(serde_json::from_value(snapshot.state)?);
                continue;
            }
            let data: PersistedAccount = serde_json::from_value(snapshot.state)?;
            anyhow::ensure!(data.version == 1, "unsupported Codex session snapshot version");
            let mut account = AccountSessions::default();
            for binding in data.bindings {
                for id in [&binding.assignment.session_id, &binding.assignment.thread_id]
                    .into_iter()
                    .chain(binding.assignment.parent_thread_id.as_ref())
                {
                    uuid::Uuid::parse_str(id)
                        .map_err(|_| anyhow::anyhow!("invalid admitted Codex UUID"))?;
                }
                account.bindings.insert(binding.key, Binding {
                    assignment: binding.assignment,
                    last_seen: Some(instant(binding.last_seen_ms, now, wall)?),
                    leases: 0,
                    responses: binding
                        .responses
                        .into_iter()
                        .map(|(id, time)| Ok((id, instant(time, now, wall)?)))
                        .collect::<anyhow::Result<_>>()?,
                });
            }
            for root in data.roots {
                account.roots.insert(root.id, RootExposure {
                    owner: root.owner,
                    thread_id: root.thread_id,
                    last_seen: instant(root.last_seen_ms, now, wall)?,
                    created_at: instant(root.created_at_ms, now, wall)?,
                    draining_since: root
                        .draining_since_ms
                        .map(|time| instant(time, now, wall))
                        .transpose()?,
                });
            }
            account.new_children = data
                .new_children_ms
                .into_iter()
                .map(|time| instant(time, now, wall))
                .collect::<anyhow::Result<_>>()?;
            account.last_rotation_started = data
                .last_rotation_started_ms
                .map(|time| instant(time, now, wall))
                .transpose()?;
            account.prune(now);
            count += account.bindings.len();
            restored.insert(snapshot.account_identity, account);
        }
        if let Some(identities) = identities {
            self.identities.restore(identities, now, wall)?;
        }
        // No partial restore is published. HTTP and WS both await this barrier.
        *self.accounts.lock() = restored;
        Ok(count)
    }

    fn snapshots(&self, now: Instant, wall: i64) -> anyhow::Result<Vec<CodexSessionSnapshot>> {
        let mut accounts = self.accounts.lock();
        let mut snapshots = Vec::new();
        for (identity, account) in accounts.iter_mut() {
            account.prune(now);
            let bindings: Vec<_> = account
                .bindings
                .iter()
                .filter_map(|(key, binding)| {
                    let seen = binding.last_seen?; // Never persist a cancelled/unsent reservation.
                    Some(PersistedBinding {
                        key: key.clone(),
                        assignment: binding.assignment.clone(),
                        last_seen_ms: timestamp(
                            if binding.leases > 0 { now } else { seen },
                            now,
                            wall,
                        ),
                        responses: binding
                            .responses
                            .iter()
                            .filter(|(_, time)| {
                                now.saturating_duration_since(**time) < key.0.retention()
                            })
                            .map(|(id, time)| (id.clone(), timestamp(*time, now, wall)))
                            .collect(),
                    })
                })
                .collect();
            if bindings.is_empty() && account.roots.is_empty() {
                continue;
            }
            let roots = account
                .roots
                .iter()
                .map(|(id, root)| {
                    let pinned = account.ordinary_bindings().any(|b| {
                        b.leases > 0 && b.last_seen.is_some() && b.assignment.session_id == *id
                    });
                    PersistedRoot {
                        id: id.clone(),
                        owner: root.owner.clone(),
                        thread_id: root.thread_id.clone(),
                        last_seen_ms: timestamp(
                            if pinned { now } else { root.last_seen },
                            now,
                            wall,
                        ),
                        created_at_ms: timestamp(root.created_at, now, wall),
                        draining_since_ms: root
                            .draining_since
                            .map(|time| timestamp(time, now, wall)),
                    }
                })
                .collect();
            snapshots.push(CodexSessionSnapshot {
                kind: Default::default(),
                account_identity: identity.clone(),
                updated_at_ms: wall,
                state: serde_json::to_value(PersistedAccount {
                    version: 1,
                    bindings,
                    roots,
                    new_children_ms: account
                        .new_children
                        .iter()
                        .map(|time| timestamp(*time, now, wall))
                        .collect(),
                    last_rotation_started_ms: account
                        .last_rotation_started
                        .map(|time| timestamp(time, now, wall)),
                })?,
            });
        }
        drop(accounts);
        snapshots.push(CodexSessionSnapshot {
            kind: CodexSessionSnapshotKind::IdentityCache,
            account_identity: String::new(),
            updated_at_ms: wall,
            state: serde_json::to_value(self.identities.snapshot(now, wall))?,
        });
        Ok(snapshots)
    }

    pub(crate) async fn persist(&self, store: &dyn ControlStore) -> anyhow::Result<()> {
        let _serial = self.snapshot_lock.lock().await;
        if !self.restored.initialized() {
            return Ok(());
        }
        let wall = wall_ms();
        let snapshots = self.snapshots(Instant::now(), wall)?;
        let count = snapshots
            .iter()
            .map(|s| s.state["bindings"].as_array().map_or(0, Vec::len))
            .sum();
        if let Err(error) = store.save_codex_session_snapshots(&snapshots).await {
            self.persistence.lock().last_error = Some("snapshot_failed");
            return Err(error);
        }
        let mut status = self.persistence.lock();
        status.last_saved_at_ms = Some(wall);
        status.saved_bindings = count;
        status.last_error = None;
        Ok(())
    }

    pub fn spawn_persistence(self: &Arc<Self>, store: Arc<dyn ControlStore>) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(30)).await;
                let Some(capacity) = weak.upgrade() else {
                    break;
                };
                if let Err(error) = capacity.persist(store.as_ref()).await {
                    tracing::warn!(%error, "Codex session snapshot failed");
                }
            }
        });
    }
}
