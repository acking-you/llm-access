//! Machine-local snapshots. One coalescing writer does disk I/O off the request
//! path; resource expiry is still driven solely by the shared Arc/Weak wheel.
use std::{
    collections::HashMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{bail, Context};
use llm_access_core::store::{AdminRuntimeConfig, ProviderCodexRoute, ProviderProxyConfig};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::{oneshot, Notify};

use super::{
    digest_parts, expected_blocks, state::DiskSlots, Egress, Partition, Target, TurnStateRuntime,
};
use crate::{codex_refresh, provider::CodexAuthSnapshot, runtime::LlmAccessRuntime};

pub(super) struct DirtyOnDrop<'a>(pub &'a Notify);
impl Drop for DirtyOnDrop<'_> {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

#[derive(Default, Serialize)]
struct Status {
    enabled: bool,
    directory: Option<PathBuf>,
    restored_accounts: usize,
    restored_tickets: usize,
    discarded_accounts: usize,
    discarded_tickets: usize,
    saved_accounts: usize,
    saved_tickets: usize,
    last_saved_at_ms: Option<i64>,
    last_error: Option<String>,
}

#[derive(Default)]
pub(super) struct Persistence {
    status: Mutex<Status>,
    // Also serializes the final shutdown flush against an in-flight write.
    writer: tokio::sync::Mutex<()>,
}
impl Persistence {
    pub(super) fn status(&self) -> serde_json::Value {
        serde_json::to_value(&*self.status.lock()).expect("persistence status")
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct DiskEgress {
    id: Option<String>,
    name: Option<String>,
    proxy_url: Option<String>,
    proxy_username: Option<String>,
    proxy_password: Option<String>,
}
impl From<&Egress> for DiskEgress {
    fn from(e: &Egress) -> Self {
        Self {
            id: e.id.clone(),
            name: e.name.clone(),
            proxy_url: e.proxy.as_ref().map(|p| p.proxy_url.clone()),
            proxy_username: e.proxy.as_ref().and_then(|p| p.proxy_username.clone()),
            proxy_password: e.proxy.as_ref().and_then(|p| p.proxy_password.clone()),
        }
    }
}
impl From<DiskEgress> for Egress {
    fn from(e: DiskEgress) -> Self {
        Self {
            id: e.id,
            name: e.name,
            proxy: e.proxy_url.map(|proxy_url| ProviderProxyConfig {
                proxy_url,
                proxy_username: e.proxy_username,
                proxy_password: e.proxy_password,
            }),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct DiskPartition {
    id: String,
    account_name: String,
    credential: String,
    routing_override: Option<String>,
    last_used_ms: i64,
    gc_expires_at_ms: i64,
    next_probe_ms: i64,
    #[serde(default)]
    next_sample_not_before_ms: i64,
    #[serde(default)]
    round: Option<super::collector::SamplingRound>,
    #[serde(default)]
    refill_requested: bool,
    rejection: Option<(u16, i64)>,
    slots: DiskSlots,
}
#[derive(Serialize, Deserialize)]
struct DiskState {
    version: u32,
    accounts: Vec<DiskPartition>,
}

pub(crate) struct PersistenceHandle {
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<anyhow::Result<()>>,
}
impl PersistenceHandle {
    pub(crate) async fn shutdown(self) -> anyhow::Result<()> {
        let _ = self.stop.send(());
        self.task.await.context("join turn-state writer")?
    }
}

impl TurnStateRuntime {
    pub(crate) async fn start_persistence(
        self: &Arc<Self>,
        directory: PathBuf,
        runtime: &LlmAccessRuntime,
    ) -> anyhow::Result<PersistenceHandle> {
        let config = runtime
            .admin_config_store()
            .get_admin_runtime_config()
            .await?;
        self.configure(&config);
        self.update_proxies(
            runtime
                .admin_proxy_store()
                .list_admin_proxy_configs()
                .await?,
        );
        let path = directory.clone();
        let disk = tokio::task::spawn_blocking(move || read_snapshot(&path)).await??;
        self.persistence.status.lock().directory = Some(directory);
        if let Some(disk) = disk {
            for account in disk.accounts {
                // Store errors abort startup rather than overwriting recoverable tickets.
                let route = runtime
                    .provider_route_store()
                    .resolve_codex_account_route(&account.account_name)
                    .await?;
                if !self.restore_account(account, route.as_ref(), &config) {
                    self.persistence.status.lock().discarded_accounts += 1;
                }
            }
        }
        self.persistence.status.lock().enabled = true;
        // Validate and atomically replace the old snapshot before serving traffic.
        self.flush_persistence().await?;
        let weak = Arc::downgrade(self);
        let dirty = self.dirty.clone();
        let (stop, mut shutdown) = oneshot::channel();
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown => break,
                    _ = dirty.notified() => {},
                }
                // Coalesce request renewals and multi-ticket collection rounds.
                tokio::select! {
                    _ = &mut shutdown => break,
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {},
                }
                let Some(runtime) = weak.upgrade() else {
                    return Ok(());
                };
                if let Err(error) = runtime.flush_persistence().await {
                    tracing::error!(%error, "turn-state local snapshot failed");
                    drop(runtime);
                    // Retry disk failures at a bounded rate; this is not a GC loop.
                    tokio::select! {
                        _ = &mut shutdown => break,
                        _ = tokio::time::sleep(Duration::from_secs(5)) => dirty.notify_one(),
                    }
                }
            }
            if let Some(runtime) = weak.upgrade() {
                runtime.flush_persistence().await?;
            }
            Ok(())
        });
        Ok(PersistenceHandle {
            stop,
            task,
        })
    }

    fn restore_account(
        &self,
        disk: DiskPartition,
        route: Option<&ProviderCodexRoute>,
        config: &AdminRuntimeConfig,
    ) -> bool {
        let now = chrono::Utc::now().timestamp_millis();
        if disk.last_used_ms > now || disk.gc_expires_at_ms <= now {
            return false;
        }
        let Some(route) = route else {
            return false;
        };
        let Ok(ctx) = codex_refresh::oauth_context(&route.auth_json) else {
            return false;
        };
        let auth = CodexAuthSnapshot {
            access_token: ctx.access_token,
            account_id: ctx.account_id,
            installation_id: route.installation_id.clone(),
            is_fedramp_account: ctx.is_fedramp_account,
        };
        let upstream = crate::provider::codex_auth::codex_upstream_base_url();
        let override_id = disk.routing_override.as_deref().unwrap_or_default();
        let id = digest_parts(&[
            &route.account_name,
            auth.account_id.as_deref().unwrap_or_default(),
            &upstream,
            override_id,
        ]);
        let credential = digest_parts(&[
            &auth.access_token,
            auth.account_id.as_deref().unwrap_or_default(),
            &route.rpm_identity,
            &upstream,
            override_id,
        ]);
        if disk.id != id {
            return false;
        }
        let credential_unchanged = disk.credential == credential;
        let mut state = self.inner.lock();
        if state.partitions.len() >= config.codex_turn_state.max_sessions as usize {
            return false;
        }
        let blocks = expected_blocks(&config.codex_turn_state, &auth);
        let candidate_count = disk.slots.len();
        let slots = super::state::Slots::restore(
            disk.slots,
            blocks,
            &config.codex_turn_state,
            now,
            &state.proxies,
        );
        let restored_count = slots.len();
        let deadline = tokio::time::Instant::now()
            + Duration::from_millis((disk.gc_expires_at_ms - now) as u64);
        state.next_generation = state.next_generation.wrapping_add(1);
        let target = Target {
            id: id.clone(),
            generation: state.next_generation,
            credential: credential.clone(),
            account_name: route.account_name.clone(),
            model: config.codex_turn_state.collection_model.clone(),
            routing_override: disk.routing_override,
            blocks,
            account_egress: Egress {
                id: None,
                name: None,
                proxy: route.proxy.clone(),
            },
        };
        let last_used = tokio::time::Instant::now()
            .checked_sub(Duration::from_millis((now - disk.last_used_ms) as u64))
            .unwrap_or_else(tokio::time::Instant::now);
        state.partitions.insert(
            id,
            Partition {
                dirty: self.dirty.clone(),
                target,
                slots,
                last_used_ms: disk.last_used_ms,
                last_used,
                next_probe_ms: disk.next_probe_ms.max(disk.next_sample_not_before_ms),
                next_sample_not_before_ms: disk.next_sample_not_before_ms,
                round: disk.round.filter(|round| round.attempt < round.limit),
                probing: false,
                refill_requested: disk.refill_requested,
                probes: 0,
                accepted: 0,
                business_responses: 0,
                business_accepted: 0,
                injections: 0,
                shape_rejections: 0,
                last_result: "restored_from_disk",
                last_probe_ms: None,
            },
            deadline,
        );
        if let Some(rejection) = disk
            .rejection
            .filter(|(_, until)| credential_unchanged && *until > now)
        {
            state.rejections.insert(credential, rejection, deadline);
        }
        let mut status = self.persistence.status.lock();
        status.restored_accounts += 1;
        status.restored_tickets += restored_count;
        status.discarded_tickets += candidate_count.saturating_sub(restored_count);
        true
    }

    async fn flush_persistence(&self) -> anyhow::Result<()> {
        let _writer = self.persistence.writer.lock().await;
        let directory = self
            .persistence
            .status
            .lock()
            .directory
            .clone()
            .context("missing turn-state directory")?;
        let now = chrono::Utc::now().timestamp_millis();
        let snapshot = {
            let mut state = self.inner.lock();
            let policy = state.config.clone();
            let rejected: HashMap<_, _> = state
                .rejections
                .values()
                .map(|r| (r.key().clone(), *r))
                .collect();
            let accounts = state
                .partitions
                .values_mut()
                .map(|mut p| {
                    let blocks = p.target.blocks;
                    p.slots.maintain(blocks, &policy, now);
                    DiskPartition {
                        id: p.target.id.clone(),
                        account_name: p.target.account_name.clone(),
                        credential: p.target.credential.clone(),
                        routing_override: p.target.routing_override.clone(),
                        last_used_ms: p.last_used_ms,
                        gc_expires_at_ms: now.saturating_add(p.remaining().as_millis() as i64),
                        next_probe_ms: p.next_probe_ms,
                        next_sample_not_before_ms: p.next_sample_not_before_ms,
                        round: p.round.clone(),
                        refill_requested: p.refill_requested,
                        rejection: rejected
                            .get(&p.target.credential)
                            .copied()
                            .filter(|(_, until)| *until > now),
                        slots: p.slots.disk_snapshot(),
                    }
                })
                .collect();
            DiskState {
                version: 1,
                accounts,
            }
        };
        let accounts = snapshot.accounts.len();
        let tickets = snapshot.accounts.iter().map(|p| p.slots.len()).sum();
        let result = tokio::task::spawn_blocking(move || write_snapshot(&directory, &snapshot))
            .await
            .context("join turn-state disk write")
            .and_then(|r| r);
        let mut status = self.persistence.status.lock();
        match &result {
            Ok(()) => {
                status.saved_accounts = accounts;
                status.saved_tickets = tickets;
                status.last_saved_at_ms = Some(now);
                status.last_error = None;
            },
            Err(error) => status.last_error = Some(error.to_string()),
        }
        result
    }
}

fn read_snapshot(directory: &Path) -> anyhow::Result<Option<DiskState>> {
    fs::create_dir_all(directory).context("create local turn-state directory")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(directory, fs::Permissions::from_mode(0o700))?;
    }
    let path = directory.join("tickets.json");
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let state: DiskState =
        serde_json::from_slice(&bytes).context("parse local turn-state snapshot")?;
    if state.version != 1 {
        bail!("unsupported turn-state snapshot version {}", state.version);
    }
    Ok(Some(state))
}
fn write_snapshot(directory: &Path, state: &DiskState) -> anyhow::Result<()> {
    let path = directory.join("tickets.json.tmp");
    let mut options = fs::OpenOptions::new();
    options.create(true).truncate(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&path).context("open turn-state snapshot")?;
    let bytes = serde_json::to_vec(state)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    fs::rename(&path, directory.join("tickets.json"))?;
    fs::File::open(directory)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderMap;

    use super::{
        super::{
            state::{Slots, TicketSource},
            tests::{auth, key, request, ticket},
        },
        *,
    };

    fn fixture(
        directory: &Path,
    ) -> (Arc<TurnStateRuntime>, ProviderCodexRoute, AdminRuntimeConfig) {
        let runtime = Arc::new(TurnStateRuntime::default());
        let config = AdminRuntimeConfig::default();
        let mut route = crate::provider::tests::codex_route_for_account("persisted", "token");
        route.auth_json = r#"{"access_token":"token","account_id":"account-id"}"#.into();
        let injection = runtime
            .select(
                &key("k"),
                &route,
                &auth("token"),
                &request("gpt-5.5"),
                &HeaderMap::new(),
                &config,
            )
            .expect("enroll");
        let now = chrono::Utc::now().timestamp_millis();
        {
            let mut state = runtime.inner.lock();
            let mut p = state
                .partitions
                .get_mut(injection.partition.as_ref().expect("id"))
                .expect("partition");
            for index in 0..5 {
                p.slots.offer(
                    ticket(now - 60_000 + i64::from(index) * 1000, 10, index),
                    Egress {
                        id: None,
                        name: None,
                        proxy: None,
                    },
                    10,
                    &config.codex_turn_state,
                    now,
                    TicketSource::Business,
                );
            }
        }
        fs::create_dir_all(directory).expect("directory");
        runtime.persistence.status.lock().directory = Some(directory.to_owned());
        (runtime, route, config)
    }

    #[tokio::test]
    async fn restart_preserves_sampling_deadline_round_and_fallback_cursor() {
        let dir = tempfile::tempdir().expect("directory");
        let (runtime, route, config) = fixture(dir.path());
        let now = chrono::Utc::now().timestamp_millis();
        {
            let mut state = runtime.inner.lock();
            let mut p = state.partitions.values_mut().next().expect("partition");
            for _ in 0..5 {
                let selected = p
                    .slots
                    .acquire(10, &config.codex_turn_state, now)
                    .expect("healthy");
                assert!(p.slots.mark_suspected_invalid(&selected, now));
            }
            assert_eq!(
                p.slots
                    .acquire(10, &config.codex_turn_state, now)
                    .expect("first")
                    .version,
                1
            );
            p.round = Some(super::super::collector::SamplingRound {
                id: "round-restart".into(),
                trigger: "unhealthy_ticket".into(),
                attempt: 2,
                limit: 5,
                started_at_ms: now,
            });
            p.next_sample_not_before_ms = now + 120_000;
            p.next_probe_ms = now + 140_000;
        }
        runtime.flush_persistence().await.expect("save");
        let disk = read_snapshot(dir.path()).expect("read").expect("snapshot");
        let restored = TurnStateRuntime::default();
        restored.configure(&config);
        assert!(restored.restore_account(
            disk.accounts.into_iter().next().expect("account"),
            Some(&route),
            &config
        ));
        let mut state = restored.inner.lock();
        let mut p = state.partitions.values_mut().next().expect("partition");
        assert_eq!(p.next_probe_ms, now + 140_000);
        assert_eq!(p.next_sample_not_before_ms, now + 120_000);
        let round = p.round.as_ref().expect("pending round");
        assert_eq!(round.id, "round-restart");
        assert_eq!((round.attempt, round.limit), (2, 5));
        assert_eq!(
            p.slots
                .acquire(10, &config.codex_turn_state, now)
                .expect("next")
                .version,
            2
        );
    }

    #[tokio::test]
    async fn restart_preserves_five_tickets_original_expiry_gc_and_pause() {
        let dir = tempfile::tempdir().expect("directory");
        let (runtime, route, config) = fixture(dir.path());
        {
            let mut state = runtime.inner.lock();
            let mut p = state.partitions.values_mut().next().expect("pool");
            let now = chrono::Utc::now().timestamp_millis();
            let snapshot = p
                .slots
                .acquire(10, &config.codex_turn_state, now)
                .expect("ticket");
            assert!(p.slots.mark_suspected_invalid(&snapshot, now));
        }
        let before = runtime.status(&config);
        let id = before["sessions"][0]["id"].as_str().expect("id").to_owned();
        {
            let mut state = runtime.inner.lock();
            state
                .partitions
                .get_mut(&id)
                .expect("partition")
                .refill_requested = true;
            let credential = state
                .partitions
                .get(&id)
                .expect("partition")
                .target
                .credential
                .clone();
            state.rejections.insert(
                credential,
                (429, chrono::Utc::now().timestamp_millis() + 30_000),
                tokio::time::Instant::now() + Duration::from_secs(3600),
            );
        }
        runtime.flush_persistence().await.expect("save");
        drop(runtime);
        let disk = read_snapshot(dir.path()).expect("read").expect("snapshot");
        let restored = TurnStateRuntime::default();
        restored.configure(&config);
        assert!(restored.restore_account(
            disk.accounts.into_iter().next().expect("account"),
            Some(&route),
            &config
        ));
        let after = restored.status(&config);
        assert_eq!(after["sessions"][0]["ticket_count"], 5);
        assert_eq!(after["sessions"][0]["refill_requested"], true);
        assert_eq!(
            after["sessions"][0]["tickets"][0]["suspected_invalid_at_ms"],
            before["sessions"][0]["tickets"][0]["suspected_invalid_at_ms"]
        );
        assert!(!after["sessions"][0]["tickets"][0]["suspected_invalid_at_ms"].is_null());
        assert_eq!(
            after["sessions"][0]["active"]["ticket"]["value"],
            before["sessions"][0]["active"]["ticket"]["value"]
        );
        assert_eq!(
            after["sessions"][0]["active"]["expires_at_ms"],
            before["sessions"][0]["active"]["expires_at_ms"]
        );
        assert_eq!(
            after["sessions"][0]["last_used_at_ms"],
            before["sessions"][0]["last_used_at_ms"]
        );
        assert_eq!(after["sessions"][0]["rejected_status"], 429);
        assert!(
            after["sessions"][0]["gc_remaining_seconds"]
                .as_u64()
                .expect("remaining")
                <= 3600
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(dir.path().join("tickets.json"))
                    .expect("file")
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
    }

    #[tokio::test]
    async fn restore_discards_changed_accounts_removed_accounts_and_expired_retention() {
        let dir = tempfile::tempdir().expect("directory");
        let (runtime, route, config) = fixture(dir.path());
        runtime.flush_persistence().await.expect("save");
        for kind in 0..3 {
            let mut disk = read_snapshot(dir.path())
                .expect("read")
                .expect("snapshot")
                .accounts
                .remove(0);
            let mut route = route.clone();
            if kind == 0 {
                route.auth_json =
                    r#"{"access_token":"rotated","account_id":"other-account"}"#.into();
            }
            if kind == 2 {
                disk.gc_expires_at_ms = 0;
            }
            let restored = TurnStateRuntime::default();
            assert!(!restored.restore_account(disk, (kind != 1).then_some(&route), &config));
            assert_eq!(restored.inner.lock().partitions.len(), 0);
        }
    }

    #[tokio::test]
    async fn snapshot_revalidates_health_expiry_and_does_not_erase_on_invalid_response() {
        let dir = tempfile::tempdir().expect("directory");
        let (runtime, _, config) = fixture(dir.path());
        runtime.flush_persistence().await.expect("save");
        let path = dir.path().join("tickets.json");
        let mut disk: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).expect("file")).expect("json");
        let values = disk["accounts"][0]["slots"]["tickets"]
            .as_array_mut()
            .expect("tickets");
        values[0]["value"] = serde_json::json!("invalid");
        values[1]["value"] =
            serde_json::json!(ticket(chrono::Utc::now().timestamp_millis(), 11, 90).value);
        values[2]["value"] = serde_json::json!(
            ticket(chrono::Utc::now().timestamp_millis() - 3_600_000, 10, 91).value
        );
        let slots: DiskSlots =
            serde_json::from_value(disk["accounts"][0]["slots"].clone()).expect("slots");
        let now = chrono::Utc::now().timestamp_millis();
        let restored = Slots::restore(slots, 10, &config.codex_turn_state, now, &HashMap::new());
        assert_eq!(restored.len(), 2);
        assert!(restored.response_rejected(Some("invalid"), 10, &config.codex_turn_state, now));
        assert_eq!(restored.len(), 2);
        fs::write(path, b"broken").expect("corrupt fixture");
        assert!(
            read_snapshot(dir.path()).is_err(),
            "corruption is explicit, never silently overwritten"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn shared_wheel_expiry_notifies_writer_and_empty_snapshot_replaces_old_file() {
        let dir = tempfile::tempdir().expect("directory");
        let (runtime, _, _) = fixture(dir.path());
        runtime.flush_persistence().await.expect("save");
        for _ in 0..3601 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
        assert_eq!(runtime.inner.lock().partitions.len(), 0);
        runtime.dirty.notified().await;
        runtime.flush_persistence().await.expect("save empty");
        assert!(read_snapshot(dir.path())
            .expect("read")
            .expect("snapshot")
            .accounts
            .is_empty());
    }
}

#[cfg(test)]
mod write_failure_tests {
    use super::*;
    #[tokio::test]
    async fn failed_write_is_observable_and_next_write_recovers() {
        let dir = tempfile::tempdir().expect("directory");
        let runtime = TurnStateRuntime::default();
        let missing = dir.path().join("missing");
        runtime.persistence.status.lock().directory = Some(missing.clone());
        assert!(runtime.flush_persistence().await.is_err());
        assert!(runtime.persistence.status.lock().last_error.is_some());
        fs::create_dir(&missing).expect("repair directory");
        runtime.flush_persistence().await.expect("retry");
        assert!(runtime.persistence.status.lock().last_error.is_none());
        assert!(runtime.persistence.status.lock().last_saved_at_ms.is_some());
    }
}
