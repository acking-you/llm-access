//! Usage event journal sink for the API process.

use std::{
    fs,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{anyhow, Context};
use async_trait::async_trait;
use llm_access_core::{
    store::{AdminRuntimeConfig, UsageEventSink},
    usage::UsageEvent,
};
use llm_usage_journal::{
    recover_orphan_active_files, retention, JournalConfig, JournalStatusSnapshot, JournalWriter,
};

/// Writer abstraction used to keep diagnostic write failures non-fatal.
pub(crate) trait JournalUsageWriter: Send {
    /// Append a batch of usage events.
    fn append_usage_events(&mut self, events: &[UsageEvent]) -> anyhow::Result<()>;

    /// A failed strict append must allow retrying the same events safely.
    fn append_usage_events_strict(&mut self, events: &[UsageEvent]) -> anyhow::Result<()> {
        self.append_usage_events(events)
    }

    /// Consume a batch when the caller already owns its diagnostic payloads.
    fn append_usage_events_owned(&mut self, events: Vec<UsageEvent>) -> anyhow::Result<()> {
        self.append_usage_events(&events)
    }

    /// Run timer-driven maintenance such as idle rollover.
    fn maintain(&mut self) -> anyhow::Result<()>;
}

/// Usage-event sink that writes compact local journal files.
pub struct JournalUsageEventSink {
    writer: Mutex<Box<dyn JournalUsageWriter>>,
    status: Arc<JournalStatusReadState>,
    write_failures_total: AtomicU64,
}

impl JournalUsageEventSink {
    /// Open a journal sink using the current runtime settings.
    pub fn open(root_dir: PathBuf, runtime_config: &AdminRuntimeConfig) -> anyhow::Result<Self> {
        let writer = DiskJournalUsageWriter::open(root_dir, runtime_config)?;
        let status = Arc::clone(&writer.status);
        Ok(Self::from_writer(writer, status))
    }

    #[cfg(test)]
    pub(crate) fn open_for_tests(root_dir: PathBuf) -> anyhow::Result<Self> {
        Self::open(root_dir, &AdminRuntimeConfig::default())
    }

    fn from_writer<W>(writer: W, status: Arc<JournalStatusReadState>) -> Self
    where
        W: JournalUsageWriter + 'static,
    {
        Self {
            writer: Mutex::new(Box::new(writer)),
            status,
            write_failures_total: AtomicU64::new(0),
        }
    }

    /// Append without hiding a write error. Managed usage consumers retain
    /// their record and backpressure new requests until this succeeds.
    pub(crate) fn append_usage_events_strict(&self, events: &[UsageEvent]) -> anyhow::Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        let result = self
            .writer
            .lock()
            .map_err(|_| anyhow!("usage journal writer mutex poisoned"))
            .and_then(|mut writer| writer.append_usage_events_strict(events));
        if result.is_err() {
            self.write_failures_total.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    /// Return producer-side journal status.
    pub fn status_snapshot(&self) -> anyhow::Result<JournalStatusSnapshot> {
        self.status
            .snapshot(self.write_failures_total.load(Ordering::Relaxed))
    }

    /// Run producer-side maintenance without requiring new usage events.
    pub fn maintain(&self) {
        let result = self
            .writer
            .lock()
            .map_err(|_| anyhow!("usage journal writer mutex poisoned"))
            .and_then(|mut writer| writer.maintain());
        if let Err(err) = result {
            self.write_failures_total.fetch_add(1, Ordering::Relaxed);
            tracing::error!("llm access usage journal maintenance failed: {err:#}");
        }
    }
}

#[async_trait]
impl UsageEventSink for JournalUsageEventSink {
    async fn append_usage_event(&self, event: &UsageEvent) -> anyhow::Result<()> {
        self.append_usage_events(std::slice::from_ref(event)).await
    }

    async fn append_usage_events(&self, events: &[UsageEvent]) -> anyhow::Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        let result = self
            .writer
            .lock()
            .map_err(|_| anyhow!("usage journal writer mutex poisoned"))
            .and_then(|mut writer| writer.append_usage_events(events));
        if let Err(err) = result {
            self.write_failures_total.fetch_add(1, Ordering::Relaxed);
            tracing::error!(
                count = events.len(),
                "dropped llm access usage journal events: {err:#}"
            );
        }
        Ok(())
    }

    async fn append_usage_events_owned(&self, events: Vec<UsageEvent>) -> anyhow::Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        let count = events.len();
        let result = self
            .writer
            .lock()
            .map_err(|_| anyhow!("usage journal writer mutex poisoned"))
            .and_then(|mut writer| writer.append_usage_events_owned(events));
        if let Err(err) = result {
            self.write_failures_total.fetch_add(1, Ordering::Relaxed);
            tracing::error!(count, "dropped llm access usage journal events: {err:#}");
        }
        Ok(())
    }
}

struct JournalStatusReadState {
    root_dir: PathBuf,
    enabled: bool,
    active_sequence: AtomicU64,
}

impl JournalStatusReadState {
    fn snapshot(&self, write_failures_total: u64) -> anyhow::Result<JournalStatusSnapshot> {
        let sealed = sealed_stats(&self.root_dir)?;
        let sequence = self.active_sequence.load(Ordering::Acquire);
        let active_path = self
            .root_dir
            .join("active")
            .join(format!("usage-{sequence:012}.open"));
        Ok(JournalStatusSnapshot {
            journal_enabled: self.enabled,
            journal_root: self.root_dir.display().to_string(),
            active_file_sequence: Some(sequence),
            active_file_bytes: fs::metadata(active_path).map(|m| m.len()).unwrap_or(0),
            sealed_file_count: sealed.file_count,
            sealed_bytes: sealed.bytes,
            oldest_sealed_age_ms: sealed.oldest_age_ms,
            dropped_files_total: 0,
            dropped_unconsumed_files_total: 0,
            write_failures_total,
        })
    }
}

struct DiskJournalUsageWriter {
    enabled: bool,
    status: Arc<JournalStatusReadState>,
    config: JournalConfig,
    writer: JournalWriter,
}

impl DiskJournalUsageWriter {
    fn open(root_dir: PathBuf, runtime_config: &AdminRuntimeConfig) -> anyhow::Result<Self> {
        let config = journal_config_from_runtime(root_dir, runtime_config);
        let recovery = recover_orphan_active_files(&config)?;
        if recovery.recovered_files > 0
            || recovery.deleted_empty_files > 0
            || recovery.quarantined_files > 0
        {
            tracing::info!(
                recovered_files = recovery.recovered_files,
                deleted_empty_files = recovery.deleted_empty_files,
                quarantined_files = recovery.quarantined_files,
                "completed orphan active usage journal recovery before opening producer"
            );
        }
        let writer = JournalWriter::open(config.clone())?;
        let status = Arc::new(JournalStatusReadState {
            root_dir: config.root_dir.clone(),
            enabled: runtime_config.usage_journal_enabled,
            active_sequence: AtomicU64::new(writer.active_file_sequence()),
        });
        Ok(Self {
            enabled: runtime_config.usage_journal_enabled,
            status,
            writer,
            config,
        })
    }

    fn should_seal(&self) -> anyhow::Result<bool> {
        if !self.writer.has_written_events() {
            return Ok(false);
        }
        let active_file_bytes = self.writer.active_file_bytes()?;
        let age_ms = now_ms().saturating_sub(self.writer.created_at_ms());
        Ok(active_file_bytes >= self.config.max_file_bytes
            || age_ms as u64 >= self.config.max_file_age_ms)
    }

    fn seal_current_writer(&mut self) -> anyhow::Result<()> {
        self.writer.recover_failed_append()?;
        let old_writer =
            std::mem::replace(&mut self.writer, JournalWriter::open(self.config.clone())?);
        self.status
            .active_sequence
            .store(self.writer.active_file_sequence(), Ordering::Release);
        let sealed = old_writer.seal_current_file()?;
        tracing::debug!(path = %sealed.display(), "sealed llm access usage journal");
        let _report = retention::enforce_retention(&self.config)?;
        Ok(())
    }
}

impl JournalUsageWriter for DiskJournalUsageWriter {
    fn append_usage_events_strict(&mut self, events: &[UsageEvent]) -> anyhow::Result<()> {
        if !self.enabled {
            return Ok(());
        }
        // Rotation can fail independently of append. Do it BEFORE this event
        // so retrying never writes a successfully persisted payload twice.
        if self.should_seal()? {
            self.seal_current_writer()?;
        }
        self.writer.append_events_and_flush(events)
    }

    fn append_usage_events(&mut self, events: &[UsageEvent]) -> anyhow::Result<()> {
        if !self.enabled {
            return Ok(());
        }
        self.writer.append_events(events)?;
        self.writer.flush()?;
        if self.should_seal()? {
            self.seal_current_writer()?;
        }
        Ok(())
    }

    fn append_usage_events_owned(&mut self, events: Vec<UsageEvent>) -> anyhow::Result<()> {
        if !self.enabled {
            return Ok(());
        }
        self.writer.append_events_owned(events)?;
        self.writer.flush()?;
        if self.should_seal()? {
            self.seal_current_writer()?;
        }
        Ok(())
    }

    fn maintain(&mut self) -> anyhow::Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if self.should_seal()? {
            self.seal_current_writer()?;
        }
        Ok(())
    }
}

pub(crate) fn journal_config_from_runtime(
    root_dir: PathBuf,
    runtime_config: &AdminRuntimeConfig,
) -> JournalConfig {
    JournalConfig {
        root_dir,
        max_file_bytes: runtime_config.usage_journal_max_file_bytes.max(1),
        max_file_age_ms: runtime_config.usage_journal_max_file_age_ms.max(1),
        max_files: usize::try_from(runtime_config.usage_journal_max_files.max(1))
            .unwrap_or(usize::MAX),
        block_target_uncompressed_bytes: usize::try_from(
            runtime_config
                .usage_journal_block_target_uncompressed_bytes
                .max(1),
        )
        .unwrap_or(usize::MAX),
        block_max_events: usize::try_from(runtime_config.usage_journal_block_max_events.max(1))
            .unwrap_or(usize::MAX),
        fsync_interval_ms: runtime_config.usage_journal_fsync_interval_ms,
        zstd_level: i32::try_from(runtime_config.usage_journal_zstd_level).unwrap_or(3),
        consumer_lease_ms: runtime_config.usage_journal_consumer_lease_ms.max(1),
        delete_bad_files: runtime_config.usage_journal_delete_bad_files,
    }
}

#[derive(Default)]
struct SealedJournalStats {
    file_count: u64,
    bytes: u64,
    oldest_age_ms: Option<i64>,
}

fn sealed_stats(root_dir: &Path) -> anyhow::Result<SealedJournalStats> {
    let sealed_dir = root_dir.join("sealed");
    if !sealed_dir.exists() {
        return Ok(SealedJournalStats::default());
    }
    let mut stats = SealedJournalStats::default();
    for entry in fs::read_dir(&sealed_dir)
        .with_context(|| format!("failed to read sealed journal dir `{}`", sealed_dir.display()))?
    {
        let entry = entry?;
        let metadata = entry.metadata()?;
        if !metadata.is_file() {
            continue;
        }
        stats.file_count = stats.file_count.saturating_add(1);
        stats.bytes = stats.bytes.saturating_add(metadata.len());
        if let Ok(modified) = metadata.modified() {
            if let Ok(duration) = modified.duration_since(UNIX_EPOCH) {
                let age_ms = now_ms().saturating_sub(duration.as_millis() as i64);
                stats.oldest_age_ms = Some(
                    stats
                        .oldest_age_ms
                        .map_or(age_ms, |oldest| oldest.max(age_ms)),
                );
            }
        }
    }
    Ok(stats)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use llm_access_core::{
        provider::{ProtocolFamily, ProviderType},
        store::{AdminRuntimeConfig, UsageEventSink},
        usage::{UsageEvent, UsageStreamDetails, UsageTiming},
    };

    use super::{JournalUsageEventSink, JournalUsageWriter};

    #[tokio::test]
    async fn journal_sink_writes_event_without_duckdb() {
        let root = tempfile::tempdir().expect("tempdir");
        let sink =
            JournalUsageEventSink::open_for_tests(root.path().to_path_buf()).expect("open sink");

        sink.append_usage_event(&test_usage_event("evt-api-journal"))
            .await
            .expect("append");

        let status = sink.status_snapshot().expect("status");
        assert_eq!(status.active_file_sequence, Some(0));
        assert_eq!(status.write_failures_total, 0);
    }

    #[tokio::test]
    async fn journal_sink_drops_diagnostic_event_on_write_failure() {
        let root = tempfile::tempdir().expect("status root");
        let status = std::sync::Arc::new(super::JournalStatusReadState {
            root_dir: root.path().to_path_buf(),
            enabled: false,
            active_sequence: std::sync::atomic::AtomicU64::new(0),
        });
        let sink = JournalUsageEventSink::from_writer(FailingJournalWriter, status);

        sink.append_usage_event(&test_usage_event("evt-drop"))
            .await
            .expect("diagnostic drop is non-fatal");

        let status = sink.status_snapshot().expect("status");
        assert_eq!(status.write_failures_total, 1);
    }

    #[test]
    fn strict_journal_append_reports_failure_to_the_retrying_consumer() {
        let root = tempfile::tempdir().expect("journal fault-injection fixture");
        let status = std::sync::Arc::new(super::JournalStatusReadState {
            root_dir: root.path().to_path_buf(),
            enabled: true,
            active_sequence: std::sync::atomic::AtomicU64::new(0),
        });
        let sink = JournalUsageEventSink::from_writer(FailingJournalWriter, status);
        let event = test_usage_event("retained-for-retry");
        assert!(sink
            .append_usage_events_strict(std::slice::from_ref(&event))
            .is_err());
        assert_eq!(
            sink.status_snapshot()
                .expect("journal fault-injection fixture")
                .write_failures_total,
            1
        );
    }

    #[test]
    fn strict_append_rotation_failure_does_not_duplicate_the_retried_payload() {
        let root = tempfile::tempdir().expect("journal fault-injection fixture");
        let sink = JournalUsageEventSink::open(root.path().to_path_buf(), &AdminRuntimeConfig {
            usage_journal_max_file_bytes: 1,
            ..AdminRuntimeConfig::default()
        })
        .expect("journal fault-injection fixture");
        sink.append_usage_events_strict(&[test_usage_event("before")])
            .expect("journal fault-injection fixture");
        let sealed = root.path().join("sealed");
        std::fs::remove_dir(&sealed).expect("journal fault-injection fixture");
        std::fs::write(&sealed, b"block rotation").expect("journal fault-injection fixture");
        assert!(sink
            .append_usage_events_strict(&[test_usage_event("retry")])
            .is_err());
        std::fs::remove_file(&sealed).expect("journal fault-injection fixture");
        std::fs::create_dir(&sealed).expect("journal fault-injection fixture");
        sink.append_usage_events_strict(&[test_usage_event("retry")])
            .expect("journal fault-injection fixture");
        sink.maintain();
        let mut ids: Vec<_> = std::fs::read_dir(sealed)
            .expect("journal fault-injection fixture")
            .map(|entry| entry.expect("journal fault-injection fixture").path())
            .flat_map(|path| {
                llm_usage_journal::JournalReader::open(&path)
                    .expect("journal fault-injection fixture")
                    .read_all_batches()
                    .expect("journal fault-injection fixture")
            })
            .flat_map(|batch| batch.events.into_iter().map(|event| event.event_id))
            .collect();
        ids.sort();
        assert_eq!(ids, ["before", "retry"]);
    }

    #[tokio::test]
    async fn journal_sink_startup_recovers_orphan_active_files() {
        let root = tempfile::tempdir().expect("tempdir");
        let config = llm_usage_journal::JournalConfig::new(root.path().to_path_buf());
        let mut writer = llm_usage_journal::JournalWriter::open(config.clone()).expect("writer 0");
        writer
            .append_events(&[test_usage_event("evt-sealed")])
            .expect("append sealed");
        writer.seal_current_file().expect("seal writer 0");

        let mut orphan_writer =
            llm_usage_journal::JournalWriter::open(config).expect("writer orphan");
        orphan_writer
            .append_events(&[test_usage_event("evt-orphan-active")])
            .expect("append orphan");
        orphan_writer.flush().expect("flush orphan");
        drop(orphan_writer);
        std::fs::remove_file(root.path().join("writer-state.sqlite3")).expect("drop writer state");
        let conn =
            rusqlite::Connection::open(root.path().join("consumer-state.sqlite3")).expect("sqlite");
        conn.execute_batch(
            "CREATE TABLE consumed_files (
                file_sequence INTEGER PRIMARY KEY,
                file_digest TEXT NOT NULL,
                event_count INTEGER NOT NULL,
                imported_at_ms INTEGER NOT NULL
             ) STRICT, WITHOUT ROWID;",
        )
        .expect("schema");
        conn.execute(
            "INSERT INTO consumed_files (file_sequence, file_digest, event_count, imported_at_ms)
             VALUES (234, 'digest', 1, 1)",
            [],
        )
        .expect("row");
        drop(conn);

        let sink =
            JournalUsageEventSink::open_for_tests(root.path().to_path_buf()).expect("open sink");
        let status = sink.status_snapshot().expect("status");

        assert_eq!(status.active_file_sequence, Some(236));
        let active_entries = std::fs::read_dir(root.path().join("active"))
            .expect("read active dir")
            .count();
        assert_eq!(active_entries, 1);
        let sealed_entries = std::fs::read_dir(root.path().join("sealed"))
            .expect("read sealed dir")
            .count();
        assert_eq!(sealed_entries, 2);
    }

    #[tokio::test]
    async fn journal_sink_maintenance_seals_aged_active_file_without_new_events() {
        let root = tempfile::tempdir().expect("tempdir");
        let runtime_config = AdminRuntimeConfig {
            usage_journal_max_file_age_ms: 1,
            ..AdminRuntimeConfig::default()
        };
        let sink = JournalUsageEventSink::open(root.path().to_path_buf(), &runtime_config)
            .expect("open sink");

        sink.append_usage_event(&test_usage_event("evt-aged"))
            .await
            .expect("append");
        std::thread::sleep(std::time::Duration::from_millis(10));
        sink.maintain();

        let status = sink.status_snapshot().expect("status");
        assert_eq!(status.sealed_file_count, 1);
        assert_eq!(status.active_file_sequence, Some(1));
    }

    #[tokio::test]
    async fn status_does_not_wait_for_compression_writer_lock() {
        let root = tempfile::tempdir().expect("tempdir");
        let sink = std::sync::Arc::new(
            JournalUsageEventSink::open_for_tests(root.path().to_path_buf()).expect("sink"),
        );
        let guard = sink.writer.lock().expect("hold compressor lock");
        let reader = std::sync::Arc::clone(&sink);
        let (tx, rx) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            let _ = tx.send(reader.status_snapshot());
        });
        let snapshot = rx.recv_timeout(std::time::Duration::from_secs(1));
        drop(guard);
        thread.join().expect("join status reader");
        assert_eq!(
            snapshot
                .expect("status must not wait for writer")
                .expect("status")
                .active_file_sequence,
            Some(0)
        );
    }

    struct FailingJournalWriter;

    impl JournalUsageWriter for FailingJournalWriter {
        fn append_usage_events(&mut self, _events: &[UsageEvent]) -> anyhow::Result<()> {
            anyhow::bail!("intentional journal failure")
        }

        fn maintain(&mut self) -> anyhow::Result<()> {
            Ok(())
        }
    }

    fn test_usage_event(event_id: &str) -> UsageEvent {
        UsageEvent {
            event_id: event_id.to_string(),
            created_at_ms: 1_700_000_000_000,
            provider_type: ProviderType::Kiro,
            protocol_family: ProtocolFamily::Anthropic,
            key_id: "key-1".to_string(),
            key_name: "for-yangshu".to_string(),
            account_name: Some("acct-1".to_string()),
            account_group_id_at_event: Some("group-1".to_string()),
            route_strategy_at_event: None,
            request_method: "POST".to_string(),
            request_url: "/v1/messages".to_string(),
            endpoint: "/v1/messages".to_string(),
            model: Some("claude-opus-4-7".to_string()),
            mapped_model: Some("claude-opus-4-7".to_string()),
            status_code: 200,
            request_body_bytes: Some(17),
            quota_failover_count: 0,
            retry: Default::default(),
            routing_diagnostics_json: Some("{\"route\":\"fixed\"}".to_string()),
            input_uncached_tokens: 10,
            input_cached_tokens: 20,
            output_tokens: 30,
            billable_tokens: 40,
            credit_usage: Some("0.12".to_string()),
            usage_missing: false,
            credit_usage_missing: false,
            client_ip: "127.0.0.1".to_string(),
            ip_region: "local".to_string(),
            request_headers_json: "{\"user-agent\":\"test\"}".to_string(),
            upstream_request: Default::default(),
            last_message_content: Some("hello".to_string()),
            client_request_body_json: Some("{\"model\":\"m\"}".to_string().into()),
            upstream_request_body_json: Some("{\"upstream\":true}".to_string().into()),
            full_request_json: Some("{\"model\":\"m\"}".to_string().into()),
            error_message: None,
            error_body: None,
            error_class: None,
            session_blocked: false,
            response_image_count: None,
            response_body: None,
            timing: UsageTiming::default(),
            stream: UsageStreamDetails::default(),
        }
    }
}
