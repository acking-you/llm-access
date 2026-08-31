//! Usage-journal emission for Cursor AgentService/Run requests.

use std::{
    fs,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Mutex,
    },
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::Context;
use llm_access_core::usage::UsageEvent;
use llm_usage_journal::{recover_orphan_active_files, retention, JournalConfig, JournalWriter};

use crate::observe::JournalStatus;

/// Journal wrapper that never fails the HTTP path on write errors.
pub struct CursorUsageJournal {
    config: JournalConfig,
    publish_sealed_dir: Option<PathBuf>,
    writer: Option<Mutex<JournalWriter>>,
    write_failures: AtomicU64,
}

impl CursorUsageJournal {
    /// Open a journal under `root`, or a disabled sink.
    pub fn open(root: PathBuf, enabled: bool) -> anyhow::Result<Self> {
        Self::open_with_publish(root, enabled, None)
    }

    /// Open a producer journal and optionally publish sealed files into the
    /// shared worker `sealed/` directory.
    pub fn open_with_publish(
        root: PathBuf,
        enabled: bool,
        publish_sealed_dir: Option<PathBuf>,
    ) -> anyhow::Result<Self> {
        if !enabled {
            return Ok(Self {
                config: JournalConfig::new(root),
                publish_sealed_dir,
                writer: None,
                write_failures: AtomicU64::new(0),
            });
        }
        let config = JournalConfig::new(root);
        let recovery = recover_orphan_active_files(&config)?;
        if recovery.recovered_files > 0
            || recovery.deleted_empty_files > 0
            || recovery.quarantined_files > 0
        {
            tracing::info!(
                recovered_files = recovery.recovered_files,
                deleted_empty_files = recovery.deleted_empty_files,
                quarantined_files = recovery.quarantined_files,
                "recovered Cursor usage journal orphans"
            );
        }
        let writer = JournalWriter::open(config.clone())?;
        Ok(Self {
            config,
            publish_sealed_dir,
            writer: Some(Mutex::new(writer)),
            write_failures: AtomicU64::new(0),
        })
    }

    /// Disabled journal for tests.
    pub fn disabled() -> Self {
        Self {
            config: JournalConfig::new(PathBuf::from("/dev/null")),
            publish_sealed_dir: None,
            writer: None,
            write_failures: AtomicU64::new(0),
        }
    }

    /// Append one usage event. Write failures are counted, not returned.
    pub fn emit(&self, event: UsageEvent) {
        let Some(writer) = &self.writer else {
            return;
        };
        let Ok(mut writer) = writer.lock() else {
            self.write_failures.fetch_add(1, Ordering::Relaxed);
            return;
        };
        if writer.append_events(&[event]).is_err() || writer.flush().is_err() {
            self.write_failures.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if let Err(error) =
            maybe_seal(&mut writer, &self.config, self.publish_sealed_dir.as_deref(), false)
        {
            tracing::error!(%error, "failed to seal Cursor usage journal");
            self.write_failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Timer-driven seal when the active file is old enough.
    pub fn maintain(&self) {
        let Some(writer) = &self.writer else {
            return;
        };
        let Ok(mut writer) = writer.lock() else {
            self.write_failures.fetch_add(1, Ordering::Relaxed);
            return;
        };
        if let Err(error) =
            maybe_seal(&mut writer, &self.config, self.publish_sealed_dir.as_deref(), false)
        {
            tracing::error!(%error, "Cursor usage journal maintenance failed");
            self.write_failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Operator snapshot.
    pub fn status(&self) -> JournalStatus {
        let active_path = self.writer.as_ref().and_then(|writer| {
            writer
                .lock()
                .ok()
                .map(|writer| writer.active_path().display().to_string())
        });
        JournalStatus {
            enabled: self.writer.is_some(),
            active_path,
            write_failures: self.write_failures.load(Ordering::Relaxed),
        }
    }
}

impl Drop for CursorUsageJournal {
    fn drop(&mut self) {
        let Some(writer) = self.writer.take() else {
            return;
        };
        let Ok(mut writer) = writer.into_inner() else {
            return;
        };
        let _ = maybe_seal(&mut writer, &self.config, self.publish_sealed_dir.as_deref(), true);
    }
}

fn maybe_seal(
    writer: &mut JournalWriter,
    config: &JournalConfig,
    publish_sealed_dir: Option<&Path>,
    force: bool,
) -> anyhow::Result<()> {
    if !writer.has_written_events() {
        return Ok(());
    }
    if !force {
        let active_file_bytes = writer.active_file_bytes()?;
        let age_ms = now_ms().saturating_sub(writer.created_at_ms());
        if active_file_bytes < config.max_file_bytes && (age_ms as u64) < config.max_file_age_ms {
            return Ok(());
        }
    }
    let old = std::mem::replace(writer, JournalWriter::open(config.clone())?);
    let sealed = old.seal_current_file()?;
    if let Some(publish) = publish_sealed_dir {
        publish_sealed_file(&sealed, publish)?;
    }
    let _ = retention::enforce_retention(config)?;
    Ok(())
}

fn publish_sealed_file(sealed: &Path, publish_dir: &Path) -> anyhow::Result<()> {
    fs::create_dir_all(publish_dir)
        .with_context(|| format!("create shared sealed journal dir `{}`", publish_dir.display()))?;
    let name = sealed
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "usage.journal".into());
    let dest = publish_dir.join(format!("cursor-{name}"));
    if fs::rename(sealed, &dest).is_ok() {
        return Ok(());
    }
    fs::copy(sealed, &dest).with_context(|| {
        format!("copy sealed Cursor journal `{}` to `{}`", sealed.display(), dest.display())
    })?;
    let _ = fs::remove_file(sealed);
    Ok(())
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
        usage::UsageEvent,
    };

    use super::CursorUsageJournal;

    fn event(id: &str) -> UsageEvent {
        UsageEvent {
            event_id: id.into(),
            created_at_ms: 1,
            provider_type: ProviderType::Cursor,
            protocol_family: ProtocolFamily::Anthropic,
            key_id: "cursor-http".into(),
            key_name: "cursor-http".into(),
            ..UsageEvent::default()
        }
    }

    #[test]
    fn drop_seals_written_events() {
        let root = tempfile::tempdir().expect("tempdir");
        let journal = CursorUsageJournal::open(root.path().to_path_buf(), true).expect("open");
        journal.emit(event("evt-1"));
        drop(journal);
        let sealed = root.path().join("sealed");
        let count = std::fs::read_dir(&sealed)
            .expect("sealed")
            .filter(|entry| {
                entry
                    .as_ref()
                    .map(|entry| entry.path().is_file())
                    .unwrap_or(false)
            })
            .count();
        assert!(count >= 1, "drop should seal the active Cursor journal");
    }
}
