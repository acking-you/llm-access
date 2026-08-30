//! Usage-journal emission for Cursor AgentService/Run requests.

use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Mutex,
    },
};

use llm_access_core::usage::UsageEvent;
use llm_usage_journal::{JournalConfig, JournalWriter};

use crate::observe::JournalStatus;

/// Journal wrapper that never fails the HTTP path on write errors.
pub struct CursorUsageJournal {
    writer: Option<Mutex<JournalWriter>>,
    write_failures: AtomicU64,
    active_path: Option<PathBuf>,
}

impl CursorUsageJournal {
    /// Open a journal under `root`, or a disabled sink.
    pub fn open(root: PathBuf, enabled: bool) -> anyhow::Result<Self> {
        if !enabled {
            return Ok(Self {
                writer: None,
                write_failures: AtomicU64::new(0),
                active_path: None,
            });
        }
        let config = JournalConfig::new(root);
        let writer = JournalWriter::open(config)?;
        let active_path = Some(writer.active_path().to_path_buf());
        Ok(Self {
            writer: Some(Mutex::new(writer)),
            write_failures: AtomicU64::new(0),
            active_path,
        })
    }

    /// Disabled journal for tests.
    pub fn disabled() -> Self {
        Self {
            writer: None,
            write_failures: AtomicU64::new(0),
            active_path: None,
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
        }
    }

    /// Operator snapshot.
    pub fn status(&self) -> JournalStatus {
        JournalStatus {
            enabled: self.writer.is_some(),
            active_path: self
                .active_path
                .as_ref()
                .map(|path| path.display().to_string()),
            write_failures: self.write_failures.load(Ordering::Relaxed),
        }
    }
}
